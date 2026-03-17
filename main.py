"""
Geo worker service: consumes timeseries tasks (fieldId, tiles, fromDate, toDate) from RabbitMQ,
fetches metrics from Google Earth Engine, writes results to outbox.
Outbox publisher sends replies to RabbitMQ.
"""
import os
import sys
import time
import multiprocessing

import psycopg
import pika

from health import set_unhealthy, start_health_server
from storage import PgInboxStore, PgOutboxStore
from timeseries.outbox_publisher import OutboxPublisher
from timeseries.worker import GeoWorker

NUM_GEO_WORKERS = int(os.getenv("NUM_GEO_WORKERS", "2"))
NUM_OUTBOX_PUBLISHERS = int(os.getenv("NUM_OUTBOX_PUBLISHERS", "1"))

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:secret@localhost:5432/mydb",
)
RABBIT_URL = os.getenv("RABBIT_URL", "amqp://guest:guest@localhost:5672/")


def _wait_for_db(dsn: str, retries: int = 30, delay: float = 2.0) -> None:
    for i in range(retries):
        try:
            conn = psycopg.connect(dsn)
            conn.close()
            return
        except Exception as e:
            print(f"[geo-worker] DB not ready ({i + 1}/{retries}): {e}", file=sys.stderr, flush=True)
            time.sleep(delay)
    raise RuntimeError(f"DB not available after {retries} attempts")


def _wait_for_rabbit(url: str, retries: int = 30, delay: float = 2.0) -> None:
    for i in range(retries):
        try:
            params = pika.URLParameters(url)
            conn = pika.BlockingConnection(params)
            conn.close()
            return
        except Exception as e:
            print(f"[geo-worker] RabbitMQ not ready ({i + 1}/{retries}): {e}", file=sys.stderr, flush=True)
            time.sleep(delay)
    raise RuntimeError(f"RabbitMQ not available after {retries} attempts")


def _make_conn():
    return psycopg.connect(DATABASE_URL)


def _store_factory():
    conn = _make_conn()
    return PgInboxStore(conn), PgOutboxStore(conn)


def _outbox_store_factory():
    return PgOutboxStore(_make_conn())


def main() -> None:
    _wait_for_db(DATABASE_URL)
    _wait_for_rabbit(RABBIT_URL)
    start_health_server(8080)
    reconnect_failures = [0]  # use list so closure can mutate

    def on_reconnect_failure() -> None:
        reconnect_failures[0] += 1
        if reconnect_failures[0] >= 3:
            set_unhealthy()

    print(
        f"[geo-worker] starting {NUM_GEO_WORKERS} geo workers + {NUM_OUTBOX_PUBLISHERS} outbox publishers",
        file=sys.stderr,
        flush=True,
    )
    workers = []
    geo_worker = GeoWorker(store_factory=_store_factory, on_reconnect_failure=on_reconnect_failure)
    for _ in range(NUM_GEO_WORKERS):
        p = multiprocessing.Process(target=geo_worker.worker_main)
        p.start()
        workers.append(p)

    outbox_publisher = OutboxPublisher(outbox_store_factory=_outbox_store_factory)
    for _ in range(NUM_OUTBOX_PUBLISHERS):
        p = multiprocessing.Process(target=outbox_publisher.run)
        p.start()
        workers.append(p)

    try:
        for p in workers:
            p.join()
    except KeyboardInterrupt:
        for p in workers:
            p.terminate()
        for p in workers:
            p.join()


if __name__ == "__main__":
    main()
