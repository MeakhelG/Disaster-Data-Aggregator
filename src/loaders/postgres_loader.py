"""Write raw & standardized records to Postgres."""
from __future__ import annotations

import json
import logging
from typing import Any

from src.db import session

log = logging.getLogger(__name__)


def save_raw(record: dict) -> None:
    """Archive the raw payload (one row per source_id)."""
    with session() as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO raw_events(source, source_id, format, payload)
            VALUES (%s, %s, %s, %s::jsonb)
            ON CONFLICT (source, source_id) DO UPDATE
               SET payload = EXCLUDED.payload,
                   fetched_at = NOW();
            """,
            (
                record["source"],
                record["source_id"],
                record["format"],
                json.dumps(record["payload"], default=str),
            ),
        )


def upsert_disaster(std: dict[str, Any]) -> None:
    """Idempotent upsert into the result-backend `disasters` table."""
    with session() as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO disasters(
                source, source_id, event_type, title, country, region,
                latitude, longitude, magnitude, severity, occurred_at,
                keywords, group_key
            ) VALUES (
                %(source)s, %(source_id)s, %(event_type)s, %(title)s,
                %(country)s, %(region)s, %(latitude)s, %(longitude)s,
                %(magnitude)s, %(severity)s,
                NULLIF(%(occurred_at)s, '')::timestamptz,
                %(keywords)s, %(group_key)s
            )
            ON CONFLICT (source, source_id) DO UPDATE SET
                event_type  = EXCLUDED.event_type,
                title       = EXCLUDED.title,
                country     = EXCLUDED.country,
                region      = EXCLUDED.region,
                latitude    = EXCLUDED.latitude,
                longitude   = EXCLUDED.longitude,
                magnitude   = EXCLUDED.magnitude,
                severity    = EXCLUDED.severity,
                occurred_at = EXCLUDED.occurred_at,
                keywords    = EXCLUDED.keywords,
                group_key   = EXCLUDED.group_key,
                loaded_at   = NOW();
            """,
            std,
        )
