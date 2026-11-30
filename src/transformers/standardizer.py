"""Standardize records from USGS / BMKG / NASA EONET / CSV into ONE schema.

Target schema:
    {
        "source":      str,
        "source_id":   str,
        "event_type":  str | None,
        "title":       str,
        "country":     str | None,
        "region":      str | None,
        "latitude":    float | None,
        "longitude":   float | None,
        "magnitude":   float | None,
        "occurred_at": iso-8601 str | None,
        "raw_text":    str,          # narasi utk NLP
    }
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any


def _as_float(x: Any) -> float | None:
    if x is None:
        return None
    parts = str(x).split()
    if not parts:
        return None
    try:
        return float(parts[0])
    except (TypeError, ValueError):
        return None


def _usgs(rec: dict) -> dict:
    p = rec["payload"]
    props  = p.get("properties", {})
    geom   = p.get("geometry", {}) or {}
    coords = geom.get("coordinates") or [None, None, None]
    occurred = None
    if props.get("time"):
        occurred = datetime.fromtimestamp(props["time"] / 1000, tz=timezone.utc).isoformat()
    place = props.get("place") or ""
    return {
        "event_type": "earthquake",
        "title":      props.get("title") or f"M{props.get('mag')} earthquake",
        "country":    None,                 # USGS tidak selalu ada; place = free text
        "region":     place,
        "latitude":   _as_float(coords[1]),
        "longitude":  _as_float(coords[0]),
        "magnitude":  _as_float(props.get("mag")),
        "occurred_at": occurred,
        "raw_text":   f"{props.get('title','')} {place}".strip(),
    }


def _bmkg(rec: dict) -> dict:
    p = rec["payload"]
    # BMKG koordinat kadang "6.19 LS" / "106.42 BT" — ambil angkanya saja
    lat = _as_float(p.get("Lintang"))
    lon = _as_float(p.get("Bujur"))
    if "LS" in str(p.get("Lintang", "")):    lat = -(lat or 0) if lat else None
    if "BB" in str(p.get("Bujur", "")):      lon = -(lon or 0) if lon else None
    wilayah = p.get("Wilayah") or ""
    datetime_str = p.get("DateTime") or f"{p.get('Tanggal','')} {p.get('Jam','')}"
    return {
        "event_type": "earthquake",
        "title":      f"Gempa M{p.get('Magnitude')} {wilayah}",
        "country":    "Indonesia",
        "region":     wilayah,
        "latitude":   lat,
        "longitude":  lon,
        "magnitude":  _as_float(p.get("Magnitude")),
        "occurred_at": datetime_str,
        "raw_text":   f"{wilayah} {p.get('Potensi','')}".strip(),
    }


# NASA EONET category id → event_type kanonis sistem kita
_EONET_CATEGORY_MAP = {
    "earthquakes":   "earthquake",
    "floods":        "flood",
    "volcanoes":     "volcano",
    "severeStorms":  "cyclone",
    "wildfires":     "wildfire",
    "landslides":    "landslide",
    "drought":       "drought",
    "snow":          "snow",
    "dustHaze":      "dust-haze",
    "tempExtremes":  "temperature-extreme",
    "seaLakeIce":    "sea-ice",
    "waterColor":    "water-color",
    "manmade":       "manmade",
}


def _eonet(rec: dict) -> dict:
    """Ambil event terakhir dari array geometry (lokasi terkini)."""
    p = rec["payload"]
    cats = p.get("categories") or []
    cat_id = (cats[0].get("id") if cats else "") or ""
    event_type = _EONET_CATEGORY_MAP.get(cat_id, "other")

    geom = p.get("geometry") or []
    last = geom[-1] if geom else {}
    coords = last.get("coordinates") or [None, None]
    occurred = last.get("date")

    # Magnitude hanya bermakna untuk gempa; untuk wildfire unit = hectare
    # dsb. → simpan hanya ketika bersifat numerik generik untuk gempa.
    mag = None
    if event_type == "earthquake":
        mag = _as_float(last.get("magnitudeValue"))

    title = p.get("title") or "EONET event"
    sources_list = p.get("sources") or []
    source_label = ", ".join(s.get("id", "") for s in sources_list) or ""

    return {
        "event_type":  event_type,
        "title":       title,
        "country":     None,            # EONET tidak secara eksplisit
        "region":      source_label or None,
        "latitude":   _as_float(coords[1]) if len(coords) >= 2 else None,
        "longitude":  _as_float(coords[0]) if len(coords) >= 2 else None,
        "magnitude":   mag,
        "occurred_at": occurred,
        "raw_text":    f"{title} {p.get('description') or ''}".strip(),
    }


def _csv(rec: dict) -> dict:
    p = rec["payload"]
    return {
        "event_type": (p.get("event_type") or "other").lower(),
        "title":      p.get("title") or "Historical disaster",
        "country":    p.get("country"),
        "region":     p.get("region"),
        "latitude":   _as_float(p.get("latitude")),
        "longitude":  _as_float(p.get("longitude")),
        "magnitude":  _as_float(p.get("magnitude")),
        "occurred_at": p.get("occurred_at"),
        "raw_text":   f"{p.get('title','')} {p.get('description','')}".strip(),
    }


_DISPATCH = {
    "usgs":  _usgs,
    "bmkg":  _bmkg,
    "eonet": _eonet,
    "csv":   _csv,
}


def standardize(record: dict) -> dict:
    """record is an extractor output; returns standardized dict."""
    src = record["source"]
    if src not in _DISPATCH:
        raise ValueError(f"unknown source: {src}")
    base = {
        "source":    src,
        "source_id": record["source_id"],
    }
    base.update(_DISPATCH[src](record))
    return base
