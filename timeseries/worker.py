"""
Воркер: получает задание {fieldId, tiles, fromDate, toDate}, для каждого тайла и каждой даты
запрашивает метрики из Google Earth Engine, возвращает {fieldId, timeseries: [...]}.

Используется batch-подход: reduceRegions (все тайлы за один GEE-вызов),
ERA5 один раз на дату (11 km пиксель — одинаков для всего поля),
ThreadPoolExecutor для параллелизма по датам.
"""
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
import os
import signal
import sys
from typing import Any, Callable, Protocol

from messaging import FatalError, MessageContext, RabbitConsumer
from storage import OutboxStore

from timeseries.gee_metrics import (
    _ensure_ee,
    build_tile_fc,
    process_date_batch,
)


class StoreFactory(Protocol):
    def __call__(self):
        """Return (inbox_store, outbox_store) with process-local DB connections."""
        ...


MAIN_EXCHANGE = "field.geo.exchange"
DLX_EXCHANGE = "field.geo.dlx"
MAIN_QUEUE = "field.geo.main"
RETRY_QUEUE = "field.geo.retry"
DEAD_QUEUE = "field.geo.dlq"
RABBIT_URL = os.getenv("RABBIT_URL", "amqp://guest:guest@localhost:5672/")
GEE_MAX_WORKERS = int(os.getenv("GEE_MAX_WORKERS", "4"))


def _parse_date(s: str) -> datetime:
    """Принимает 'YYYY-MM-DD'."""
    return datetime.strptime(s.strip()[:10], "%Y-%m-%d")


def _sample_dates(from_date: datetime, to_date: datetime) -> list[str]:
    """Адаптивное семплирование дат: шаг зависит от длины периода."""
    total_days = (to_date - from_date).days + 1
    if total_days <= 30:
        step = 1
    elif total_days <= 90:
        step = 5
    elif total_days <= 365:
        step = 7
    else:
        step = 10
    dates: list[str] = []
    d = from_date
    while d <= to_date:
        dates.append(d.strftime("%Y-%m-%d"))
        d += timedelta(days=step)
    last = to_date.strftime("%Y-%m-%d")
    if dates[-1] != last:
        dates.append(last)
    return dates


def _tile_id(t: dict[str, Any]) -> int | str:
    """Идентификатор тайла: tileId (int) или tile_id (str из tile-worker)."""
    if "tileId" in t:
        return t["tileId"]
    if "tile_id" in t:
        return t["tile_id"]
    return t.get("grid_x", 0), t.get("grid_y", 0)


def _tile_geometry(t: dict[str, Any]) -> dict[str, Any] | None:
    """Геометрия тайла для GEE: geometry (clipped) или tile_geom."""
    return t.get("geometry") or t.get("tile_geom")


class GeoWorker:
    """Обрабатывает задания timeseries: tiles + date range → GEE metrics → outbox."""

    def __init__(self, store_factory: StoreFactory, on_reconnect_failure: Callable[[], None] | None = None):
        self.store_factory = store_factory
        self.on_reconnect_failure = on_reconnect_failure

    def worker_main(self) -> None:
        inbox_store, outbox_store = self.store_factory()
        consumer = RabbitConsumer(
            main_exchange=MAIN_EXCHANGE,
            main_queue=MAIN_QUEUE,
            dead_exchange=DLX_EXCHANGE,
            retry_queue=RETRY_QUEUE,
            dead_queue=DEAD_QUEUE,
            process_message=self.process,
            inbox_store=inbox_store,
            on_success=lambda res, ctx, *, commit=True: self._on_success(res, ctx, outbox_store, commit=commit),
            on_reconnect_failure=self.on_reconnect_failure,
        )
        consumer.connect(RABBIT_URL)
        consumer.declare()
        consumer.start()

        def shutdown(*_):
            consumer.shutdown()
            sys.exit(0)

        signal.signal(signal.SIGINT, shutdown)
        signal.signal(signal.SIGTERM, shutdown)

    def _on_success(
        self,
        result: dict[str, Any],
        ctx: MessageContext,
        outbox_store: OutboxStore,
        *,
        commit: bool = True,
    ) -> None:
        if not ctx.reply_to:
            return
        outbox_store.insert(
            message_key=ctx.message_id,
            correlation_id=ctx.correlation_id,
            reply_to=ctx.reply_to,
            payload=result,
            commit=commit,
        )

    def process(self, payload: dict[str, Any]) -> dict[str, Any]:
        """
        Вход:
          field_id / fieldId (UUID string or int),
          tiles: [{ tile_id / tileId, geometry / tile_geom, ... }],
          from_date / fromDate, to_date / toDate (YYYY-MM-DD)

        Выход:
          { field_id, timeseries: [ { tile_id, date, ndvi, ndmi, ... }, ... ] }
        """
        raw_fid = payload.get("field_id") or payload.get("fieldId", 0)
        field_id = raw_fid  # UUID string from backend, int from scripts
        tiles = payload.get("tiles") or []
        from_s = payload.get("from_date") or payload.get("fromDate")
        to_s = payload.get("to_date") or payload.get("toDate")
        print(
            f"[geo-worker] job field_id={field_id} started, tiles={len(tiles)}, from={from_s} to={to_s}",
            file=sys.stderr,
            flush=True,
        )
        if not from_s or not to_s:
            return {"field_id": field_id, "timeseries": []}
        from_d = _parse_date(str(from_s))
        to_d = _parse_date(str(to_s))
        if from_d > to_d:
            return {"field_id": field_id, "timeseries": []}

        tiles_with_geom = [(t, _tile_id(t), _tile_geometry(t)) for t in tiles if _tile_geometry(t)]
        if not tiles_with_geom:
            return {"field_id": field_id, "timeseries": []}

        dates = _sample_dates(from_d, to_d)
        total_days_raw = (to_d - from_d).days + 1
        step = max(1, total_days_raw // max(len(dates), 1))
        n_tiles = len(tiles_with_geom)
        tile_ids = [tid for _, tid, _ in tiles_with_geom]
        tile_geojsons = [geom for _, _, geom in tiles_with_geom]

        print(
            f"[geo-worker] batch: {n_tiles} тайлов × {len(dates)} дат "
            f"(шаг {step}д из {total_days_raw}д) = {len(dates)} reduceRegions-вызовов, "
            f"{GEE_MAX_WORKERS} потоков",
            file=sys.stderr, flush=True,
        )

        _ee = _ensure_ee()
        tile_fc = build_tile_fc(tile_geojsons)
        field_geom = tile_fc.geometry()
        field_centroid = field_geom.centroid(1)

        timeseries: list[dict[str, Any]] = []
        try:
            done = 0
            with ThreadPoolExecutor(max_workers=GEE_MAX_WORKERS) as pool:
                futures = {
                    pool.submit(
                        process_date_batch,
                        tile_fc, n_tiles, field_geom, field_centroid, date_str,
                    ): date_str
                    for date_str in dates
                }
                for future in as_completed(futures):
                    date_str = futures[future]
                    rows = future.result()
                    for i, row in enumerate(rows):
                        row["tile_id"] = tile_ids[i]
                        row["date"] = date_str
                    timeseries.extend(rows)
                    done += 1
                    print(
                        f"[geo-worker] progress: {done}/{len(dates)} дат "
                        f"({done * n_tiles}/{len(dates) * n_tiles} тайл-дат)",
                        file=sys.stderr, flush=True,
                    )
        except Exception as e:
            if type(e).__name__ == "EEException" or "ee_exception" in str(type(e).__module__):
                raise FatalError(str(e)) from e
            raise

        timeseries.sort(key=lambda r: (str(r.get("tile_id", "")), r.get("date", "")))
        print(
            f"[geo-worker] job field_id={field_id} done, timeseries rows={len(timeseries)}",
            file=sys.stderr,
            flush=True,
        )
        return {"field_id": field_id, "timeseries": timeseries}
