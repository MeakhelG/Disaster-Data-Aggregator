"""Extract worker.

Consumes jobs from `extract.queue` (routing key `extract.<source>`).
For each job it runs the matching extractor and publishes each raw record
to the exchange with routing key `transform.<source>`.
"""
from __future__ import annotations

import logging
import time

from src.config import EXTRACT_QUEUE, WORKER_NAME
from src.db import log_job
from src.extractors import EXTRACTORS
from src.mq import MQ

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [extract] %(message)s",
)
log = logging.getLogger(WORKER_NAME)


def handle(routing_key: str, payload: dict) -> None:
    """payload: {"source": "usgs"}"""
    source = payload.get("source") or routing_key.split(".", 1)[1]
    if source not in EXTRACTORS:
        log.warning("unknown source=%s", source)
        return

    log.info("extract start source=%s key=%s", source, routing_key)
    t0 = time.perf_counter()
    count = 0

    with MQ() as mq:
        try:
            for record in EXTRACTORS[source]():
                mq.publish(f"transform.{source}", record)
                count += 1
        except Exception as exc:  # noqa: BLE001
            # --------- ALERT ---------
            # Sumber data (API eksternal) sedang offline / error.
            # Sumber lain TIDAK terdampak karena mereka berjalan di message
            # sendiri. Kegagalan ini dicatat ke `job_log` untuk audit.
            banner = "=" * 60
            log.error(
                "\n%s\n!! ALERT: SOURCE OFFLINE !!\n"
                "   source      = %s\n"
                "   routing_key = %s\n"
                "   worker      = %s\n"
                "   error       = %s\n"
                "   action      = source lain tetap berjalan; coba ulang pada tick scheduler berikutnya\n"
                "%s",
                banner, source, routing_key, WORKER_NAME, exc, banner,
            )
            log_job(WORKER_NAME, "extract", "error",
                    routing_key=routing_key, source=source,
                    message=f"SOURCE_OFFLINE: {exc}")
            return

    dt = int((time.perf_counter() - t0) * 1000)
    log.info("extract done source=%s count=%d duration=%dms", source, count, dt)
    log_job(WORKER_NAME, "extract", "ok",
            routing_key=routing_key, source=source,
            message=f"{count} records", duration_ms=dt)


def main() -> None:
    with MQ() as mq:
        log.info("%s ready — queue=%s", WORKER_NAME, EXTRACT_QUEUE)
        mq.consume(EXTRACT_QUEUE, handle)


if __name__ == "__main__":
    main()
