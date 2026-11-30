"""Periodic job scheduler — publishes extract jobs every N seconds."""
from __future__ import annotations

import logging
import signal
import sys

from apscheduler.schedulers.blocking import BlockingScheduler

from src.config import SCHEDULE_INTERVAL_SECONDS
from src.extractors import ALL_SOURCES
from src.mq import MQ

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [scheduler] %(message)s",
)
log = logging.getLogger("scheduler")


def enqueue_all() -> None:
    log.info("tick — enqueueing %d sources", len(ALL_SOURCES))
    with MQ() as mq:
        for src in ALL_SOURCES:
            mq.publish(f"extract.{src}", {"source": src})


def main() -> None:
    sched = BlockingScheduler(timezone="UTC")
    sched.add_job(
        enqueue_all,
        "interval",
        seconds=SCHEDULE_INTERVAL_SECONDS,
        next_run_time=None,  # also fire immediately
        id="extract-all",
    )
    # also fire once at startup
    enqueue_all()

    def _bye(*_):
        log.info("shutting down scheduler…")
        sched.shutdown(wait=False)
        sys.exit(0)

    signal.signal(signal.SIGINT, _bye)
    signal.signal(signal.SIGTERM, _bye)

    log.info("scheduler started, interval=%ss", SCHEDULE_INTERVAL_SECONDS)
    sched.start()


if __name__ == "__main__":
    main()
