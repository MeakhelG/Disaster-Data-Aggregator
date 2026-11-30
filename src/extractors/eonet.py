"""NASA EONET (Earth Observatory Natural Event Tracker) extractor — JSON REST.

Doc: https://eonet.gsfc.nasa.gov/docs/v3
API gratis, tanpa registrasi/API key. Mengagregasi event bencana alam dari
banyak sumber satelit NASA & mitra (GDACS, USGS, SIVolc, dll.).

Kalau fetch gagal setelah retry, exception dibiarkan naik — biar worker yang
memunculkan ALERT dan menandai job ini sebagai 'error' di `job_log`.
"""
from __future__ import annotations

import logging
from typing import Iterator

import requests
from tenacity import retry, stop_after_attempt, wait_exponential

from src.config import SOURCES

log = logging.getLogger(__name__)
URL = "https://eonet.gsfc.nasa.gov/api/v3/events"


@retry(stop=stop_after_attempt(3), wait=wait_exponential(min=1, max=8))
def _fetch(params: dict) -> dict:
    r = requests.get(URL, params=params, timeout=20)
    r.raise_for_status()
    return r.json()


def extract_eonet() -> Iterator[dict]:
    params = {
        "limit":  SOURCES.eonet_limit,
        "days":   SOURCES.eonet_days,
        "status": "all",                 # open + closed events
    }
    data = _fetch(params)
    events = data.get("events", [])
    log.info("EONET returned %d events", len(events))
    for ev in events:
        yield {
            "source":    "eonet",
            "source_id": str(ev.get("id")),
            "format":    "json",
            "payload":   ev,
        }
