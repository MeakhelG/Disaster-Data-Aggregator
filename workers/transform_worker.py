"""Transform worker.

Consumes raw records from `transform.queue` (routing key `transform.*`),
standardizes + enriches with NLP + entity-matching group key, then publishes
to `load.disaster`.
"""
from __future__ import annotations

import logging
import time

from src.config import TRANSFORM_QUEUE, WORKER_NAME
from src.db import log_job
from src.loaders import save_raw
from src.mq import MQ
from src.transformers import (
    classify_severity,
    extract_keywords,
    group_key_for,
    standardize,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [transform] %(message)s",
)
log = logging.getLogger(WORKER_NAME)


def handle(routing_key: str, payload: dict) -> None:
    """payload = extractor output dict."""
    source = payload.get("source", "?")
    t0 = time.perf_counter()
    try:
        # 1) archive raw
        save_raw(payload)

        # 2) standardize
        std = standardize(payload)

        # 3) NLP enrichment
        std["keywords"]  = extract_keywords(std.pop("raw_text", ""))
        std["severity"]  = classify_severity(std.get("event_type"),
                                             std.get("magnitude"))
        std["group_key"] = group_key_for(std)

        # 4) publish to loader
        with MQ() as mq:
            mq.publish("load.disaster", std)

    except Exception as exc:  # noqa: BLE001
        log.exception("transform failed source=%s", source)
        log_job(WORKER_NAME, "transform", "error",
                routing_key=routing_key, source=source, message=str(exc))
        return

    dt = int((time.perf_counter() - t0) * 1000)
    log.info("transform ok source=%s id=%s key=%s dt=%dms",
             std["source"], std["source_id"], std["group_key"], dt)
    log_job(WORKER_NAME, "transform", "ok",
            routing_key=routing_key, source=source,
            message=std["group_key"], duration_ms=dt)


def main() -> None:
    with MQ() as mq:
        log.info("%s ready — queue=%s", WORKER_NAME, TRANSFORM_QUEUE)
        mq.consume(TRANSFORM_QUEUE, handle)


if __name__ == "__main__":
    main()
