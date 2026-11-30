"""Extractor registry — maps a source name to a callable returning raw records.

Each extractor yields dicts of shape:
    {
        "source":    "usgs" | "bmkg" | "eonet" | "csv",
        "source_id": str,
        "format":    "json" | "xml" | "csv",
        "payload":   dict,          # raw record as parsed from source
    }
"""
from __future__ import annotations

from typing import Callable, Iterable

from .usgs import extract_usgs
from .bmkg import extract_bmkg
from .eonet import extract_eonet
from .csv_dump import extract_csv

Extractor = Callable[[], Iterable[dict]]

EXTRACTORS: dict[str, Extractor] = {
    "usgs":  extract_usgs,
    "bmkg":  extract_bmkg,
    "eonet": extract_eonet,
    "csv":   extract_csv,
}

ALL_SOURCES = tuple(EXTRACTORS.keys())
