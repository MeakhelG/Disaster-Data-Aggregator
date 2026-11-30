"""Postgres helper (psycopg 3)."""
from __future__ import annotations

import logging
import time
from contextlib import contextmanager

import psycopg

from src.config import PG

log = logging.getLogger(__name__)


def _connect(retries: int = 20, delay: float = 2.0) -> psycopg.Connection:
    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            return psycopg.connect(PG.dsn, autocommit=False)
        except psycopg.OperationalError as exc:
            last_err = exc
            log.warning("Postgres not ready (attempt %s/%s): %s", attempt, retries, exc)
            time.sleep(delay)
    raise RuntimeError(f"Could not connect to Postgres: {last_err}")


@contextmanager
def session():
    conn = _connect()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def log_job(worker_name: str, stage: str, status: str,
            routing_key: str | None = None, source: str | None = None,
            message: str | None = None, duration_ms: int | None = None) -> None:
    with session() as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO job_log(worker_name, stage, routing_key, source,
                                status, message, duration_ms)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            (worker_name, stage, routing_key, source, status, message, duration_ms),
        )
