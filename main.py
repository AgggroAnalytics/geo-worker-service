"""
Geo worker service: consumes timeseries tasks (fieldId, tiles, fromDate, toDate) from RabbitMQ,
fetches metrics from Google Earth Engine, writes results to outbox.
Outbox publisher sends replies to RabbitMQ.
"""
import os
import multiprocessing

import psycopg

from storage import PgInboxStore, PgOutboxStore
from timeseries.outbox_publisher import OutboxPublisher
from timeseries.worker import GeoWorker

NUM_GEO_WORKERS = int(os.getenv("NUM_GEO_WORKERS", "2"))
NUM_OUTBOX_PUBLISHERS = int(os.getenv("NUM_OUTBOX_PUBLISHERS", "1"))

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:secret@localhost:5432/mydb",
)


def _make_conn():
    return psycopg.connect(DATABASE_URL)


def _store_factory():
    conn = _make_conn()
    return PgInboxStore(conn), PgOutboxStore(conn)


def _outbox_store_factory():
    return PgOutboxStore(_make_conn())


def main() -> None:
    workers = []
    geo_worker = GeoWorker(store_factory=_store_factory)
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
