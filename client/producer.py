"""One-shot job producer.

Usage:
    python client/producer.py --source all
    python client/producer.py --source usgs
    python client/producer.py --source usgs,bmkg
"""
from __future__ import annotations

import argparse
import logging

from src.extractors import ALL_SOURCES
from src.mq import MQ

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [producer] %(message)s",
)
log = logging.getLogger("producer")


def parse_sources(arg: str) -> list[str]:
    if arg == "all":
        return list(ALL_SOURCES)
    return [s.strip() for s in arg.split(",") if s.strip()]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--source", "-s", default="all",
        help=f"comma-separated subset of {ALL_SOURCES} (or 'all')",
    )
    args = ap.parse_args()

    sources = parse_sources(args.source)
    log.info("publishing extract jobs for %s", sources)

    with MQ() as mq:
        for src in sources:
            mq.publish(f"extract.{src}", {"source": src})
            log.info("  → routing_key=extract.%s", src)


if __name__ == "__main__":
    main()
