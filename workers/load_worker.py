"""Load worker — writes standardized disasters into Postgres."""
from __future__ import annotations

import logging
import time

from src.config import LOAD_QUEUE, WORKER_NAME
from src.db import log_job
from src.loaders import upsert_disaster
from src.mq import MQ

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [load] %(message)s",
)
log = logging.getLogger(WORKER_NAME)


def handle(routing_key: str, payload: dict) -> None:
    source = payload.get("source", "?")
    t0 = time.perf_counter()
    try:
        upsert_disaster(payload)
    except Exception as exc:  # noqa: BLE001
        log.exception("load failed source=%s id=%s",
                      source, payload.get("source_id"))
        log_job(WORKER_NAME, "load", "error",
                routing_key=routing_key, source=source, message=str(exc))
        return

    dt = int((time.perf_counter() - t0) * 1000)
    log.info("load ok source=%s id=%s title=%r dt=%dms",
             source, payload.get("source_id"), payload.get("title"), dt)
    log_job(WORKER_NAME, "load", "ok",
            routing_key=routing_key, source=source,
            message=str(payload.get("source_id")), duration_ms=dt)


def main() -> None:
    with MQ() as mq:
        log.info("%s ready — queue=%s", WORKER_NAME, LOAD_QUEUE)
        mq.consume(LOAD_QUEUE, handle)


if __name__ == "__main__":
    main()
