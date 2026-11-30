"""Thin wrapper over pika covering: exchange/queue/binding/publish/consume.

The architecture uses ONE topic exchange `etl.exchange` and THREE queues:

    extract.queue   bound to  'extract.*'
    transform.queue bound to  'transform.*'
    load.queue      bound to  'load.*'

Workers only need to call `declare_topology()` on startup; after that they
publish to the exchange with a routing key and consume from their queue.
"""
from __future__ import annotations

import json
import logging
import time
from typing import Callable, Optional

import pika
from pika.adapters.blocking_connection import BlockingChannel

from src.config import (
    EXTRACT_BINDING, EXTRACT_QUEUE,
    LOAD_BINDING, LOAD_QUEUE,
    RABBIT,
    TRANSFORM_BINDING, TRANSFORM_QUEUE,
)

log = logging.getLogger(__name__)


def _connect(retries: int = 20, delay: float = 2.0) -> pika.BlockingConnection:
    """Connect with simple retry — RabbitMQ container needs a few seconds."""
    params = pika.ConnectionParameters(
        host=RABBIT.host,
        port=RABBIT.port,
        credentials=pika.PlainCredentials(RABBIT.user, RABBIT.password),
        heartbeat=60,
        blocked_connection_timeout=30,
    )
    last_err: Optional[Exception] = None
    for attempt in range(1, retries + 1):
        try:
            return pika.BlockingConnection(params)
        except pika.exceptions.AMQPConnectionError as exc:
            last_err = exc
            log.warning("RabbitMQ not ready (attempt %s/%s): %s", attempt, retries, exc)
            time.sleep(delay)
    raise RuntimeError(f"Could not connect to RabbitMQ: {last_err}")


def declare_topology(ch: BlockingChannel) -> None:
    """Declare exchange, queues, and bindings — idempotent."""
    ch.exchange_declare(
        exchange=RABBIT.exchange,
        exchange_type="topic",
        durable=True,
    )
    for queue, binding in (
        (EXTRACT_QUEUE,   EXTRACT_BINDING),
        (TRANSFORM_QUEUE, TRANSFORM_BINDING),
        (LOAD_QUEUE,      LOAD_BINDING),
    ):
        ch.queue_declare(queue=queue, durable=True)
        ch.queue_bind(
            exchange=RABBIT.exchange,
            queue=queue,
            routing_key=binding,
        )


class MQ:
    """Context-manager wrapper for a blocking pika connection."""

    def __init__(self) -> None:
        self.conn: Optional[pika.BlockingConnection] = None
        self.ch: Optional[BlockingChannel] = None

    def __enter__(self) -> "MQ":
        self.conn = _connect()
        self.ch = self.conn.channel()
        declare_topology(self.ch)
        # one-at-a-time: ensures work is spread across workers
        self.ch.basic_qos(prefetch_count=1)
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        try:
            if self.ch and self.ch.is_open:
                self.ch.close()
            if self.conn and self.conn.is_open:
                self.conn.close()
        except Exception:  # noqa: BLE001
            pass

    # ---------- publish ----------
    def publish(self, routing_key: str, payload: dict) -> None:
        assert self.ch is not None
        body = json.dumps(payload, default=str).encode("utf-8")
        self.ch.basic_publish(
            exchange=RABBIT.exchange,
            routing_key=routing_key,
            body=body,
            properties=pika.BasicProperties(
                content_type="application/json",
                delivery_mode=2,   # persistent
            ),
        )
        log.debug("published key=%s bytes=%d", routing_key, len(body))

    # ---------- consume ----------
    def consume(
        self,
        queue: str,
        handler: Callable[[str, dict], None],
    ) -> None:
        """Blocking consumer loop; handler(routing_key, payload)."""
        assert self.ch is not None

        def _callback(ch, method, properties, body):
            try:
                payload = json.loads(body.decode("utf-8"))
                handler(method.routing_key, payload)
                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception:  # noqa: BLE001
                log.exception("handler failed; requeue=False")
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

        self.ch.basic_consume(queue=queue, on_message_callback=_callback)
        log.info("consuming on queue=%s", queue)
        self.ch.start_consuming()
