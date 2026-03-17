"""Outbox publisher: забирает pending из БД и публикует в RabbitMQ (reply_to)."""
import json
import os
import signal
import sys
import time
from typing import Callable

import pika

from storage import OutboxRecord, OutboxStore

RABBIT_URL = os.getenv("RABBIT_URL", "amqp://guest:guest@localhost:5672/")
POLL_INTERVAL_SEC = 0.5
BATCH_SIZE = 100
RABBIT_HEARTBEAT = 60
RECONNECT_DELAY_SEC = 2.0  # pause after connection loss before reconnect


def _is_connection_error(exc: BaseException) -> bool:
    if isinstance(exc, (ConnectionResetError, BrokenPipeError, OSError)):
        return True
    if isinstance(exc, pika.exceptions.AMQPConnectionError):
        return True
    if getattr(pika.exceptions, "StreamLostError", None) and isinstance(exc, pika.exceptions.StreamLostError):
        return True
    msg = str(exc).lower()
    return "connection" in msg or "reset by peer" in msg or "broken pipe" in msg or "stream connection lost" in msg


class OutboxPublisher:
    def __init__(
        self,
        outbox_store_factory: Callable[[], OutboxStore],
        rabbit_url: str = RABBIT_URL,
        poll_interval_sec: float = POLL_INTERVAL_SEC,
        batch_size: int = BATCH_SIZE,
    ):
        self.outbox_store_factory = outbox_store_factory
        self.rabbit_url = rabbit_url
        self.poll_interval_sec = poll_interval_sec
        self.batch_size = batch_size
        self._conn = None
        self._chan = None

    def _connect(self) -> None:
        params = pika.URLParameters(self.rabbit_url)
        params.heartbeat = RABBIT_HEARTBEAT
        self._conn = pika.BlockingConnection(params)
        self._chan = self._conn.channel()
        self._chan.confirm_delivery()

    def _publish_one(self, record: OutboxRecord) -> None:
        exchange = record["exchange"] or ""
        routing_key = record["reply_to"]
        body = json.dumps(record["payload"]).encode("utf-8")
        props = pika.BasicProperties(
            content_type="application/json",
            correlation_id=record["correlation_id"],
            delivery_mode=2,
        )
        ok = self._chan.basic_publish(
            exchange=exchange,
            routing_key=routing_key,
            body=body,
            mandatory=True,
            properties=props,
        )
        if not ok:
            raise RuntimeError("Publisher confirm failed")

    def _run_once(self, store: OutboxStore) -> None:
        records = store.fetch_pending(limit=self.batch_size)
        for rec in records:
            try:
                self._publish_one(rec)
                store.mark_sent(rec["id"])
            except Exception as e:
                if _is_connection_error(e):
                    raise
                store.mark_failed(rec["id"], str(e))

    def _close_connection(self) -> None:
        try:
            if self._chan:
                self._chan.close()
        except Exception:
            pass
        try:
            if self._conn and self._conn.is_open:
                self._conn.close()
        except Exception:
            pass
        self._conn = None
        self._chan = None

    def run(self) -> None:
        store = self.outbox_store_factory()
        self._connect()
        print("[outbox publisher] started, polling", file=sys.stderr, flush=True)

        def shutdown(*_):
            self._close_connection()
            sys.exit(0)

        signal.signal(signal.SIGINT, shutdown)
        signal.signal(signal.SIGTERM, shutdown)

        consecutive_errors = 0
        while True:
            try:
                if not self._conn or not self._conn.is_open:
                    print("[outbox publisher] reconnecting to RabbitMQ...", file=sys.stderr, flush=True)
                    self._connect()
                    print("[outbox publisher] reconnected OK", file=sys.stderr, flush=True)
                self._run_once(store)
                consecutive_errors = 0
            except Exception as e:
                consecutive_errors += 1
                print(f"[outbox publisher] error ({consecutive_errors}): {e}", file=sys.stderr, flush=True)
                self._close_connection()
                # Recreate DB store in case DB connection also died
                if consecutive_errors >= 3:
                    try:
                        store = self.outbox_store_factory()
                        print("[outbox publisher] DB store recreated", file=sys.stderr, flush=True)
                    except Exception as db_err:
                        print(f"[outbox publisher] DB store recreate failed: {db_err}", file=sys.stderr, flush=True)
                delay = min(RECONNECT_DELAY_SEC * consecutive_errors, 15.0)
                print(f"[outbox publisher] retry in {delay:.1f}s...", file=sys.stderr, flush=True)
                time.sleep(delay)
                continue
            time.sleep(self.poll_interval_sec)
