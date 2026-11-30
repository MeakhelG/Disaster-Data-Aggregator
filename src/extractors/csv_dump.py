"""Historical disaster CSV dump extractor (simulating EM-DAT style)."""
from __future__ import annotations

import csv
import logging
from pathlib import Path
from typing import Iterator

from src.config import SOURCES

log = logging.getLogger(__name__)


def extract_csv() -> Iterator[dict]:
    path = Path(SOURCES.csv_dump_path)
    if not path.exists():
        log.warning("CSV dump not found at %s", path)
        return

    with path.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        count = 0
        for row in reader:
            count += 1
            sid = row.get("disaster_id") or f"csv-{count}"
            yield {
                "source":    "csv",
                "source_id": str(sid),
                "format":    "csv",
                "payload":   row,
            }
    log.info("CSV dump yielded %d rows", count)
