"""USGS Earthquake API extractor (JSON).

Doc: https://earthquake.usgs.gov/fdsnws/event/1/
Kalau fetch gagal setelah retry, exception dibiarkan naik — biar worker yang
bertanggung jawab memunculkan ALERT dan menandai job ini sebagai 'error' di
`job_log`.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Iterator

import requests
from tenacity import retry, stop_after_attempt, wait_exponential

from src.config import SOURCES

log = logging.getLogger(__name__)
URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"


@retry(stop=stop_after_attempt(3), wait=wait_exponential(min=1, max=8))
def _fetch(params: dict) -> dict:
    r = requests.get(URL, params=params, timeout=20)
    r.raise_for_status()
    return r.json()


def extract_usgs() -> Iterator[dict]:
    end = datetime.now(timezone.utc)
    start = end - timedelta(days=SOURCES.usgs_lookback_days)
    params = {
        "format":    "geojson",
        "starttime": start.strftime("%Y-%m-%d"),
        "endtime":   end.strftime("%Y-%m-%d"),
        "minmagnitude": 3.0,
        "limit": 200,
    }
    data = _fetch(params)
    features = data.get("features", [])
    log.info("USGS returned %d features", len(features))
    for feat in features:
        yield {
            "source":    "usgs",
            "source_id": str(feat.get("id")),
            "format":    "json",
            "payload":   feat,
        }
