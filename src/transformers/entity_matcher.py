"""Produce a stable `group_key` so the same event from different sources
clusters together.

Heuristic:
    key = f"{event_type}|{YYYY-MM-DD}|{round(lat,1)}|{round(lon,1)}"
If coordinates are missing fall back to normalized title.
"""
from __future__ import annotations

import re
import unicodedata

_SLUG_RE = re.compile(r"[^a-z0-9]+")


def _slug(text: str) -> str:
    text = unicodedata.normalize("NFKD", text or "")
    text = text.encode("ascii", "ignore").decode()
    return _SLUG_RE.sub("-", text.lower()).strip("-")


def group_key_for(std: dict) -> str:
    et   = std.get("event_type") or "other"
    occ  = (std.get("occurred_at") or "")[:10]   # YYYY-MM-DD
    lat  = std.get("latitude")
    lon  = std.get("longitude")
    if lat is not None and lon is not None:
        return f"{et}|{occ}|{round(lat, 1)}|{round(lon, 1)}"
    return f"{et}|{occ}|{_slug(std.get('title',''))[:40]}"


def is_similar(a: str, b: str, threshold: int = 85) -> bool:
    """Optional fuzzy helper for later de-dup passes."""
    # Lazy import so the module can be used without rapidfuzz installed
    # (the Docker image always has it; offline smoke test may not).
    from rapidfuzz import fuzz
    return fuzz.token_set_ratio(a or "", b or "") >= threshold
