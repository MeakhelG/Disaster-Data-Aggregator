"""Centralized configuration loaded from environment variables."""
from __future__ import annotations

import os
from dataclasses import dataclass
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    # python-dotenv not installed (offline smoke test); env vars already set
    pass


def _int(key: str, default: int) -> int:
    try:
        return int(os.getenv(key, default))
    except (TypeError, ValueError):
        return default


@dataclass(frozen=True)
class RabbitCfg:
    host: str = os.getenv("RABBITMQ_HOST", "localhost")
    port: int = _int("RABBITMQ_PORT", 5672)
    user: str = os.getenv("RABBITMQ_USER", "guest")
    password: str = os.getenv("RABBITMQ_PASS", "guest")
    exchange: str = os.getenv("RABBITMQ_EXCHANGE", "etl.exchange")


@dataclass(frozen=True)
class PostgresCfg:
    host: str = os.getenv("POSTGRES_HOST", "localhost")
    port: int = _int("POSTGRES_PORT", 5432)
    db: str = os.getenv("POSTGRES_DB", "etl")
    user: str = os.getenv("POSTGRES_USER", "etl")
    password: str = os.getenv("POSTGRES_PASSWORD", "etlpass")

    @property
    def dsn(self) -> str:
        return (
            f"host={self.host} port={self.port} "
            f"dbname={self.db} user={self.user} password={self.password}"
        )


@dataclass(frozen=True)
class SourceCfg:
    usgs_lookback_days: int = _int("USGS_LOOKBACK_DAYS", 1)
    eonet_limit: int = _int("EONET_LIMIT", 30)
    eonet_days:  int = _int("EONET_DAYS", 30)
    csv_dump_path: str = os.getenv("CSV_DUMP_PATH", "./data/sample_disasters.csv")
    bmkg_url: str = os.getenv(
        "BMKG_URL",
        "https://data.bmkg.go.id/DataMKG/TEWS/gempaterkini.xml",
    )


SCHEDULE_INTERVAL_SECONDS: int = _int("SCHEDULE_INTERVAL_SECONDS", 300)
WORKER_NAME: str = os.getenv("WORKER_NAME", "worker")

RABBIT = RabbitCfg()
PG = PostgresCfg()
SOURCES = SourceCfg()

# -------- Queue / routing-key convention --------
# Topic exchange `etl.exchange`:
#   routing keys         bound queue
#   extract.<source>  →  extract.queue      (topic binding `extract.*`)
#   transform.<src>   →  transform.queue    (topic binding `transform.*`)
#   load.<entity>     →  load.queue         (topic binding `load.*`)

EXTRACT_QUEUE   = "extract.queue"
TRANSFORM_QUEUE = "transform.queue"
LOAD_QUEUE      = "load.queue"

EXTRACT_BINDING   = "extract.*"
TRANSFORM_BINDING = "transform.*"
LOAD_BINDING      = "load.*"
