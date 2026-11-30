"""BMKG Indonesia earthquake XML feed extractor."""
from __future__ import annotations

import logging
from typing import Iterator

import requests
import xmltodict
from tenacity import retry, stop_after_attempt, wait_exponential

from src.config import SOURCES

log = logging.getLogger(__name__)


@retry(stop=stop_after_attempt(3), wait=wait_exponential(min=1, max=8))
def _fetch_xml() -> dict:
    r = requests.get(SOURCES.bmkg_url, timeout=20)
    r.raise_for_status()
    return xmltodict.parse(r.text)


def extract_bmkg() -> Iterator[dict]:
    doc = _fetch_xml()   # may raise — worker will surface an ALERT

    # Structure: Infogempa > gempa (list atau dict tunggal)
    gempa = (
        doc.get("Infogempa", {})
           .get("gempa")
        or []
    )
    if isinstance(gempa, dict):
        gempa = [gempa]

    log.info("BMKG returned %d events", len(gempa))
    for ev in gempa:
        # BMKG tidak selalu punya field `id`; buat ID deterministik dari tanggal+jam+lintang
        sid = f"{ev.get('Tanggal','')}-{ev.get('Jam','')}-{ev.get('Lintang','')}"
        yield {
            "source":    "bmkg",
            "source_id": sid.replace(" ", "_"),
            "format":    "xml",
            "payload":   ev,
        }
