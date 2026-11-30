"""Offline smoke test — exercises extractors + transformers tanpa Docker.

Usage:
    python scripts/smoke_offline.py
"""
from __future__ import annotations

import json
import sys
from itertools import islice
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

# Import csv_dump directly so we don't drag the whole extractors package
# (its __init__ pulls requests/tenacity which aren't needed for CSV).
import importlib.util
spec = importlib.util.spec_from_file_location(
    "csv_dump", ROOT / "src" / "extractors" / "csv_dump.py",
)
csv_mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(csv_mod)                                      # type: ignore
extract_csv = csv_mod.extract_csv

from src.transformers import (                                        # noqa: E402
    classify_severity,
    extract_keywords,
    group_key_for,
    standardize,
)


def main() -> None:
    print("--- CSV extractor ---")
    recs = list(islice(extract_csv(), 5))
    print(f"got {len(recs)} records")
    assert recs, "CSV dump kosong — cek CSV_DUMP_PATH / data/sample_disasters.csv"

    print("\n--- standardize + NLP ---")
    for r in recs:
        std = standardize(r)
        text = std.pop("raw_text", "")
        std["keywords"]  = extract_keywords(text)
        std["severity"]  = classify_severity(std["event_type"], std["magnitude"])
        std["group_key"] = group_key_for(std)
        print(json.dumps(std, ensure_ascii=False, default=str))

    print("\nOK — pipeline logic sehat, tinggal jalankan `docker compose up`.")


if __name__ == "__main__":
    main()
