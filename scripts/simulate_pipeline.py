"""End-to-end simulation WITHOUT RabbitMQ & Postgres.

Mensimulasikan pipeline ETL langsung dalam satu proses, menggunakan SQLite
in-memory sebagai pengganti Postgres (karena Docker belum tersedia).
Memperlihatkan:
  - Extract dari 4 sumber (USGS/BMKG/NASA EONET/CSV)
  - Transform + NLP + group_key
  - Load ke "disasters" & "raw_events" table
  - Query ringkas hasilnya
"""
from __future__ import annotations

import json
import sqlite3
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from src.extractors import EXTRACTORS                                 # noqa: E402
from src.transformers import (                                        # noqa: E402
    classify_severity, extract_keywords, group_key_for, standardize,
)


SCHEMA_SQLITE = """
CREATE TABLE raw_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT, source_id TEXT, format TEXT, payload TEXT,
    fetched_at TEXT DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (source, source_id)
);
CREATE TABLE disasters (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT, source_id TEXT, event_type TEXT, title TEXT,
    country TEXT, region TEXT, latitude REAL, longitude REAL,
    magnitude REAL, severity TEXT, occurred_at TEXT,
    keywords TEXT, group_key TEXT,
    loaded_at TEXT DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (source, source_id)
);
CREATE TABLE job_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    worker_name TEXT, stage TEXT, source TEXT, status TEXT,
    message TEXT, duration_ms INTEGER,
    created_at TEXT DEFAULT CURRENT_TIMESTAMP
);
"""


def banner(msg: str) -> None:
    print("\n" + "=" * 72)
    print(msg)
    print("=" * 72)


def main() -> None:
    conn = sqlite3.connect(":memory:")
    conn.executescript(SCHEMA_SQLITE)

    banner("SCHEMA DEPLOYED (SQLite, mirror dari sql/schema.sql)")
    tables = [r[0] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
    )]
    print(" tables:", tables)

    extract_counts, load_counts = {}, {}
    for src in ("csv", "usgs", "bmkg", "eonet"):
        banner(f"[EXTRACT] source={src}")
        t0 = time.perf_counter()
        try:
            raw = list(EXTRACTORS[src]())
        except Exception as exc:
            # ======== ALERT (sama seperti di extract_worker) ========
            print(f" !! ALERT: SOURCE OFFLINE — source={src}")
            print(f"    error = {exc}")
            print(f"    action = sumber lain tetap berjalan")
            conn.execute(
                "INSERT INTO job_log(worker_name,stage,source,status,message) "
                "VALUES (?,?,?,?,?)",
                ("sim-extract-1", "extract", src, "error",
                 f"SOURCE_OFFLINE: {exc}"),
            )
            conn.commit()
            continue

        dt = int((time.perf_counter() - t0) * 1000)
        extract_counts[src] = len(raw)
        print(f" OK  fetched={len(raw)} dt={dt}ms (format={raw[0]['format'] if raw else '-'})")
        conn.execute(
            "INSERT INTO job_log(worker_name,stage,source,status,message,duration_ms) "
            "VALUES (?,?,?,?,?,?)",
            ("sim-extract-1", "extract", src, "ok",
             f"{len(raw)} records", dt),
        )

        # ---- TRANSFORM + LOAD ----
        loaded = 0
        for rec in raw:
            # archive raw
            conn.execute(
                "INSERT OR REPLACE INTO raw_events(source,source_id,format,payload) "
                "VALUES (?,?,?,?)",
                (rec["source"], rec["source_id"], rec["format"],
                 json.dumps(rec["payload"], default=str)),
            )

            std = standardize(rec)
            std["keywords"]  = extract_keywords(std.pop("raw_text", ""))
            std["severity"]  = classify_severity(std["event_type"],
                                                 std["magnitude"])
            std["group_key"] = group_key_for(std)

            conn.execute(
                """INSERT OR REPLACE INTO disasters(
                    source,source_id,event_type,title,country,region,
                    latitude,longitude,magnitude,severity,occurred_at,
                    keywords,group_key
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    std["source"], std["source_id"], std["event_type"],
                    std["title"], std["country"], std["region"],
                    std["latitude"], std["longitude"], std["magnitude"],
                    std["severity"], std["occurred_at"],
                    json.dumps(std["keywords"]), std["group_key"],
                ),
            )
            loaded += 1
        load_counts[src] = loaded
        print(f" OK  transformed+loaded={loaded}")
    conn.commit()

    # ============ REPORT ============
    banner("QUERY 1 — count by source")
    rows = conn.execute(
        "SELECT source, COUNT(*) FROM disasters GROUP BY source ORDER BY 1"
    ).fetchall()
    for src, n in rows:
        print(f"  {src:<10} {n:>4}")

    banner("QUERY 2 — count by event_type × severity")
    rows = conn.execute(
        "SELECT event_type, severity, COUNT(*) FROM disasters "
        "GROUP BY event_type, severity ORDER BY event_type, severity"
    ).fetchall()
    for et, sev, n in rows:
        print(f"  {et:<12} {sev:<10} {n:>4}")

    banner("QUERY 3 — top-5 earthquakes by magnitude")
    rows = conn.execute(
        "SELECT source, title, magnitude, country, occurred_at "
        "FROM disasters WHERE event_type='earthquake' AND magnitude IS NOT NULL "
        "ORDER BY magnitude DESC LIMIT 5"
    ).fetchall()
    for src, title, mag, country, occ in rows:
        print(f"  [{src:<10}] M{mag:<4} {country or '-':<15} {title[:50]}")

    banner("QUERY 4 — entity matching (group_key muncul di >1 sumber)")
    rows = conn.execute(
        "SELECT group_key, COUNT(*) AS n, GROUP_CONCAT(source) AS srcs "
        "FROM disasters GROUP BY group_key HAVING COUNT(*) > 1 LIMIT 10"
    ).fetchall()
    if rows:
        for gk, n, srcs in rows:
            print(f"  {gk:<60} n={n} sources={srcs}")
    else:
        print("  (tidak ada overlap kali ini — tergantung window waktu API)")

    banner("QUERY 5 — job_log (observability)")
    rows = conn.execute(
        "SELECT worker_name, stage, source, status, duration_ms, "
        "SUBSTR(IFNULL(message,''),1,40) FROM job_log ORDER BY id"
    ).fetchall()
    for w, stg, src, status, dt, msg in rows:
        dt_s = f"{dt}ms" if dt else "-"
        print(f"  {w:<15} {stg:<9} {src or '-':<10} {status:<6} {dt_s:<7} {msg}")

    banner("RINGKASAN")
    print(f"  extracted : {extract_counts}")
    print(f"  loaded    : {load_counts}")


if __name__ == "__main__":
    main()
