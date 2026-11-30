"""Very small NLP helpers — keyword extraction & severity classification.

Intentionally dependency-free (no spaCy / nltk) so the container stays small;
the course only asks for *simple* NLP algorithms.
"""
from __future__ import annotations

import re
from typing import Iterable

_STOPWORDS = {
    "the", "a", "an", "and", "or", "of", "in", "on", "at", "to", "for",
    "from", "by", "with", "near", "off", "km", "mi", "earthquake", "disaster",
    "di", "yang", "dan", "atau", "pada", "ke", "oleh", "untuk", "dari",
}

_WORD_RE = re.compile(r"[A-Za-zÀ-ÿ']+")


def _tokens(text: str) -> Iterable[str]:
    for m in _WORD_RE.finditer(text or ""):
        t = m.group(0).lower()
        if t in _STOPWORDS or len(t) < 3:
            continue
        yield t


def extract_keywords(text: str, top_k: int = 5) -> list[str]:
    """Rank tokens by frequency; return top_k unique."""
    freq: dict[str, int] = {}
    for tok in _tokens(text):
        freq[tok] = freq.get(tok, 0) + 1
    return [w for w, _ in sorted(freq.items(), key=lambda kv: -kv[1])[:top_k]]


def classify_severity(event_type: str | None, magnitude: float | None) -> str:
    """Rule-based severity bucket."""
    if event_type == "earthquake" and magnitude is not None:
        if magnitude >= 7.0:   return "severe"
        if magnitude >= 5.5:   return "high"
        if magnitude >= 4.0:   return "moderate"
        return "low"
    if event_type in {"cyclone", "volcano", "tsunami"}:
        return "high"
    if event_type in {"flood", "wildfire", "landslide"}:
        return "moderate"
    return "low"
