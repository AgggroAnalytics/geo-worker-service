"""
Сбор метрик по геометрии и дате из Google Earth Engine.

Используются только датасеты с покрытием России (глобальные):
- Sentinel-2 (COPERNICUS/S2_SR_HARMONIZED): NDVI, NDMI, NDRE, GNDVI, MSAVI, NBR2, bare_soil_index, valid_pixel_ratio
- Sentinel-1 (COPERNICUS/S1_GRD): VV, VH (dB)
- ERA5-Land (ECMWF/ERA5_LAND/DAILY_AGGR): temperature_c_mean, precipitation_mm_7d/3d/30d, dry_days; для осадков до 2021 — fallback на ECMWF/ERA5/DAILY
"""
from __future__ import annotations

import logging
import os
from typing import Any

logger = logging.getLogger(__name__)

# Lazy init: ee is initialized in fetch_metrics_for_geometry_and_date when needed
ee: Any = None

# Масштаб в метрах для reduceRegion (Sentinel-2 ~10–60 m)
DEFAULT_SCALE = 30
MAX_PIXELS = 1e9

# Порог осадков (мм) для учёта "сухого" дня
DRY_DAY_THRESHOLD_MM = 0.1


def _ensure_ee() -> Any:
    global ee
    if ee is None:
        import ee as _ee
        ee = _ee
        credentials = None
        key_file = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
        if key_file and os.path.isfile(key_file):
            credentials = ee.ServiceAccountCredentials(email=None, key_file=key_file)
        project = os.environ.get("GEE_PROJECT")
        if credentials is not None:
            ee.Initialize(credentials=credentials, project=project)
        else:
            try:
                ee.Initialize(project=project)
            except Exception:
                ee.Initialize()
    return ee


def _geometry_from_geojson(geojson: dict[str, Any]) -> Any:
    _ensure_ee()
    return ee.Geometry(geojson)


def _coarse_geom(geom: Any, scale: int) -> Any:
    """Для грубых датасетов (ERA5 ~11 km) маленький полигон не содержит ни одного
    центра пикселя → reduceRegion возвращает null. Берём centroid + buffer(scale)
    чтобы гарантированно захватить пиксель."""
    return geom.centroid(1).buffer(scale)


def _safe_get(d: dict[str, Any] | None, key: str) -> float | None:
    if d is None:
        return None
    v = d.get(key)
    if v is None:
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _get_s2_indices(image: Any) -> Any:
    """Добавляет каналы индексов к изображению Sentinel-2 (B2,B3,B4,B5,B8,B11,B12)."""
    ndvi = image.normalizedDifference(["B8", "B4"]).rename("ndvi")
    ndmi = image.normalizedDifference(["B8", "B11"]).rename("ndmi")
    ndre = image.normalizedDifference(["B8", "B5"]).rename("ndre")
    gndvi = image.normalizedDifference(["B8", "B3"]).rename("gndvi")
    # MSAVI2: (2 * NIR + 1 - sqrt((2*NIR+1)^2 - 8*(NIR-Red))) / 2
    nir = image.select("B8")
    red = image.select("B4")
    msavi = (
        nir.multiply(2)
        .add(1)
        .subtract(
            nir.multiply(2)
            .add(1)
            .pow(2)
            .subtract(red.subtract(nir).multiply(8))
            .sqrt()
        )
        .divide(2)
        .rename("msavi")
    )
    nbr2 = image.normalizedDifference(["B11", "B12"]).rename("nbr2")
    # Bare Soil Index: (B11+B4)-(B8+B2) / (B11+B4)+(B8+B2)
    b11 = image.select("B11")
    b4 = image.select("B4")
    b8 = image.select("B8")
    b2 = image.select("B2")
    bsi = (
        b11.add(b4)
        .subtract(b8.add(b2))
        .divide(b11.add(b4).add(b8.add(b2)))
        .rename("bare_soil_index")
    )
    return image.addBands(ndvi).addBands(ndmi).addBands(ndre).addBands(gndvi).addBands(msavi).addBands(nbr2).addBands(bsi)


def _get_s2_for_date(geom: Any, date_str: str, scale: int = DEFAULT_SCALE, max_pixels: int = MAX_PIXELS) -> dict[str, Any] | None:
    _ee = _ensure_ee()
    day_end = _ee.Date(date_str).advance(1, "day")
    img = None
    try:
        coll = (
            _ee.ImageCollection("COPERNICUS/S2_SR_HARMONIZED")
            .filterBounds(geom)
            .filterDate(date_str, day_end.format("yyyy-MM-dd"))
            .filter(_ee.Filter.lt("CLOUDY_PIXEL_PERCENTAGE", 80))
        )
        if coll.size().getInfo() > 0:
            img = _ee.Image(coll.first())
    except Exception as e:
        logger.warning("S2 exact date %s failed: %s", date_str, e)
    if img is None:
        try:
            window_start = _ee.Date(date_str).advance(-2, "day")
            coll = (
                _ee.ImageCollection("COPERNICUS/S2_SR_HARMONIZED")
                .filterBounds(geom)
                .filterDate(window_start, day_end)
                .filter(_ee.Filter.lt("CLOUDY_PIXEL_PERCENTAGE", 80))
            )
            if coll.size().getInfo() > 0:
                img = coll.median()
            else:
                logger.info("S2: no scenes in 3-day window for %s", date_str)
                return None
        except Exception as e:
            logger.warning("S2 window for %s failed: %s", date_str, e)
            return None
    if img is None:
        return None
    img = _get_s2_indices(img)
    band_names = ["ndvi", "ndmi", "ndre", "gndvi", "msavi", "nbr2", "bare_soil_index"]
    count_all = img.select("ndvi").reduceRegion(
        reducer=_ee.Reducer.count(),
        geometry=geom,
        scale=scale,
        maxPixels=max_pixels,
        bestEffort=True,
    )
    count_valid = img.select("ndvi").unmask().reduceRegion(
        reducer=_ee.Reducer.count(),
        geometry=geom,
        scale=scale,
        maxPixels=max_pixels,
        bestEffort=True,
    )
    result = {}
    try:
        reduced = img.select(band_names).reduceRegion(
            reducer=_ee.Reducer.mean(),
            geometry=geom,
            scale=scale,
            maxPixels=max_pixels,
            bestEffort=True,
        )
        info = reduced.getInfo()
        if info:
            for b in band_names:
                result[b] = _safe_get(info, b)
        n_all = _safe_get(count_all.getInfo(), "ndvi") or 0
        n_valid = _safe_get(count_valid.getInfo(), "ndvi") or 0
        result["valid_pixel_ratio"] = (n_valid / n_all) if n_all else None
    except Exception as e:
        logger.warning("S2 reduceRegion for %s failed: %s", date_str, e)
    return result if result else None


def _get_s1_for_date(geom: Any, date_str: str, scale: int = 20, max_pixels: int = MAX_PIXELS) -> dict[str, Any] | None:
    _ee = _ensure_ee()
    image = _get_s1_image(geom, date_str)
    if image is None:
        return None
    try:
        reduced = image.reduceRegion(
            reducer=_ee.Reducer.mean(),
            geometry=geom,
            scale=scale,
            maxPixels=max_pixels,
            bestEffort=True,
        )
        info = reduced.getInfo()
        if not info:
            return None
        return {"vv": _safe_get(info, "VV"), "vh": _safe_get(info, "VH")}
    except Exception as e:
        logger.warning("S1 for %s failed: %s", date_str, e)
        return None


def _get_precipitation_and_dry_days(geom: Any, date_str: str, scale: int = 5566, max_pixels: int = MAX_PIXELS) -> dict[str, Any] | None:
    """Осадки и dry_days из ERA5-Land (глобальное покрытие). Fallback на ERA5/DAILY для дат до 2021."""
    _ee = _ensure_ee()
    end_date = _ee.Date(date_str).advance(1, "day")
    start_7 = end_date.advance(-7, "day")
    start_3 = end_date.advance(-3, "day")
    start_30 = end_date.advance(-30, "day")
    out = _get_precipitation_era5(_ee, geom, start_7, start_3, start_30, end_date, scale, max_pixels)
    if out is not None:
        return out
    # ERA5/DAILY: 1979–2020, канал total_precipitation (м)
    year = int(date_str[:4]) if date_str else 0
    if year < 2021:
        out = _get_precipitation_era5_daily(_ee, geom, start_7, start_3, start_30, end_date, scale, max_pixels)
    return out


def _get_precipitation_era5(
    _ee: Any, geom: Any,
    start_7: Any, start_3: Any, start_30: Any, end_date: Any,
    scale: int, max_pixels: int,
) -> dict[str, Any] | None:
    """Осадки из ERA5-Land (total_precipitation_sum, м → мм). Глобальное покрытие."""
    scale_era5 = 11132
    band = "total_precipitation_sum"
    region = _coarse_geom(geom, scale_era5)
    coll = _ee.ImageCollection("ECMWF/ERA5_LAND/DAILY_AGGR").select(band)
    try:
        img_7 = coll.filterDate(start_7, end_date).sum()
        img_3 = coll.filterDate(start_3, end_date).sum()
        img_30 = coll.filterDate(start_30, end_date).sum()
        r7 = img_7.reduceRegion(_ee.Reducer.mean(), region, scale_era5, maxPixels=max_pixels, bestEffort=True)
        r3 = img_3.reduceRegion(_ee.Reducer.mean(), region, scale_era5, maxPixels=max_pixels, bestEffort=True)
        r30 = img_30.reduceRegion(_ee.Reducer.mean(), region, scale_era5, maxPixels=max_pixels, bestEffort=True)
        info7, info3, info30 = r7.getInfo(), r3.getInfo(), r30.getInfo()
        logger.info("ERA5-Land precip raw: 7d=%s  3d=%s  30d=%s", info7, info3, info30)
        p7 = _safe_get(info7, band)
        p3 = _safe_get(info3, band)
        p30 = _safe_get(info30, band)
        if p7 is None and p3 is None and p30 is None:
            logger.warning("ERA5-Land precip: all values null (geom too small or no data)")
            return None
        if p7 is not None:
            p7 = p7 * 1000
        if p3 is not None:
            p3 = p3 * 1000
        if p30 is not None:
            p30 = p30 * 1000
        dry_days = None
        daily = coll.filterDate(start_7, end_date)
        try:
            daily_size = daily.size().getInfo()
            if daily_size and daily_size > 0:
                def count_dry(img):
                    return img.lt(DRY_DAY_THRESHOLD_MM / 1000.0).rename("dry")
                dry_img = daily.map(count_dry).sum().select("dry")
                dry_info = dry_img.reduceRegion(_ee.Reducer.mean(), region, scale_era5, maxPixels=max_pixels, bestEffort=True).getInfo()
                dry_days = _safe_get(dry_info, "dry")
        except Exception as dry_err:
            logger.warning("ERA5-Land dry_days for date range failed: %s", dry_err)

        return {
            "precipitation_mm_7d": round(p7, 1) if p7 is not None else None,
            "precipitation_mm_3d": round(p3, 1) if p3 is not None else None,
            "precipitation_mm_30d": round(p30, 1) if p30 is not None else None,
            "dry_days": round(dry_days) if dry_days is not None else None,
        }
    except Exception as e:
        logger.warning("ERA5-Land precipitation failed: %s", e, exc_info=True)
        return None


def _get_precipitation_era5_daily(
    _ee: Any, geom: Any,
    start_7: Any, start_3: Any, start_30: Any, end_date: Any,
    scale: int, max_pixels: int,
) -> dict[str, Any] | None:
    """Осадки из ERA5/DAILY (total_precipitation, м → мм). Доступно 1979–2020-07-09."""
    scale_era5 = 27830
    band = "total_precipitation"
    region = _coarse_geom(geom, scale_era5)
    coll = _ee.ImageCollection("ECMWF/ERA5/DAILY").select(band)
    try:
        img_7 = coll.filterDate(start_7, end_date).sum()
        img_3 = coll.filterDate(start_3, end_date).sum()
        img_30 = coll.filterDate(start_30, end_date).sum()
        r7 = img_7.reduceRegion(_ee.Reducer.mean(), region, scale_era5, maxPixels=max_pixels, bestEffort=True)
        r3 = img_3.reduceRegion(_ee.Reducer.mean(), region, scale_era5, maxPixels=max_pixels, bestEffort=True)
        r30 = img_30.reduceRegion(_ee.Reducer.mean(), region, scale_era5, maxPixels=max_pixels, bestEffort=True)
        info7, info3, info30 = r7.getInfo(), r3.getInfo(), r30.getInfo()
        p7 = _safe_get(info7, band)
        p3 = _safe_get(info3, band)
        p30 = _safe_get(info30, band)
        if p7 is not None:
            p7 = p7 * 1000
        if p3 is not None:
            p3 = p3 * 1000
        if p30 is not None:
            p30 = p30 * 1000

        dry_days = None
        daily = coll.filterDate(start_7, end_date)
        try:
            daily_size = daily.size().getInfo()
            if daily_size and daily_size > 0:
                def count_dry(img):
                    return img.lt(DRY_DAY_THRESHOLD_MM / 1000.0).rename("dry")
                dry_img = daily.map(count_dry).sum().select("dry")
                dry_info = dry_img.reduceRegion(_ee.Reducer.mean(), region, scale_era5, maxPixels=max_pixels, bestEffort=True).getInfo()
                dry_days = _safe_get(dry_info, "dry")
        except Exception as dry_err:
            logger.warning("ERA5/DAILY dry_days failed: %s", dry_err)
        return {
            "precipitation_mm_7d": round(p7, 1) if p7 is not None else None,
            "precipitation_mm_3d": round(p3, 1) if p3 is not None else None,
            "precipitation_mm_30d": round(p30, 1) if p30 is not None else None,
            "dry_days": round(dry_days) if dry_days is not None else None,
        }
    except Exception as e:
        logger.warning("ERA5/DAILY precipitation failed: %s", e, exc_info=True)
        return None


def _kelvin_to_c(k: float | None) -> float | None:
    if k is None:
        return None
    return round(k - 273.15, 1)


def _get_temperature_for_date(geom: Any, date_str: str, scale: int = 11132, max_pixels: int = MAX_PIXELS) -> dict[str, Any] | None:
    _ee = _ensure_ee()
    end = _ee.Date(date_str).advance(1, "day")
    region = _coarse_geom(geom, scale)

    # --- ERA5-Land DAILY_AGGR ---
    try:
        coll = _ee.ImageCollection("ECMWF/ERA5_LAND/DAILY_AGGR").filterDate(date_str, end)
        if coll.size().getInfo() == 0:
            logger.info("ERA5-Land: no images for %s", date_str)
        else:
            img = _ee.Image(coll.first())
            # min/max → mean
            tmean = (
                img.select("temperature_2m_min")
                .add(img.select("temperature_2m_max"))
                .divide(2)
                .rename("temperature_c_mean")
            )
            info = tmean.reduceRegion(
                reducer=_ee.Reducer.mean(), geometry=region, scale=scale,
                maxPixels=max_pixels, bestEffort=True,
            ).getInfo()
            t = _safe_get(info, "temperature_c_mean")
            if t is not None:
                return {"temperature_c_mean": _kelvin_to_c(t)}
            # fallback: temperature_2m (daily mean)
            info2 = img.select("temperature_2m").reduceRegion(
                reducer=_ee.Reducer.mean(), geometry=region, scale=scale,
                maxPixels=max_pixels, bestEffort=True,
            ).getInfo()
            t2 = _safe_get(info2, "temperature_2m")
            if t2 is not None:
                return {"temperature_c_mean": _kelvin_to_c(t2)}
            logger.info("ERA5-Land temp returned null for %s, info=%s info2=%s", date_str, info, info2)
    except Exception as e:
        logger.warning("ERA5-Land temp for %s failed: %s", date_str, e)

    # --- ERA5/DAILY (до 2020) ---
    year = int(date_str[:4]) if date_str else 0
    if year > 2020:
        return None
    try:
        coll = _ee.ImageCollection("ECMWF/ERA5/DAILY").filterDate(date_str, end)
        if coll.size().getInfo() == 0:
            logger.info("ERA5/DAILY: no images for %s", date_str)
            return None
        img = _ee.Image(coll.first())
        region_coarse = _coarse_geom(geom, 27830)
        info = img.select("mean_2m_air_temperature").reduceRegion(
            reducer=_ee.Reducer.mean(), geometry=region_coarse, scale=27830,
            maxPixels=max_pixels, bestEffort=True,
        ).getInfo()
        k = _safe_get(info, "mean_2m_air_temperature")
        if k is not None:
            return {"temperature_c_mean": _kelvin_to_c(k)}
    except Exception as e:
        logger.warning("ERA5/DAILY temp for %s failed: %s", date_str, e)

    return None


# ---------------------------------------------------------------------------
# Batch API: reduceRegions — один HTTP-вызов для всех тайлов
# ---------------------------------------------------------------------------

S2_BANDS = ["ndvi", "ndmi", "ndre", "gndvi", "msavi", "nbr2", "bare_soil_index"]

EMPTY_ROW: dict[str, Any] = {
    "ndvi": None, "ndmi": None, "ndre": None, "gndvi": None,
    "msavi": None, "nbr2": None, "bare_soil_index": None,
    "valid_pixel_ratio": None, "vv": None, "vh": None,
    "precipitation_mm_7d": None, "precipitation_mm_3d": None,
    "precipitation_mm_30d": None, "temperature_c_mean": None,
    "dry_days": None,
}


def build_tile_fc(tiles_geojson: list[dict[str, Any]]) -> Any:
    """Строит ee.FeatureCollection из списка GeoJSON-геометрий тайлов."""
    _ee = _ensure_ee()
    features = []
    for i, geojson in enumerate(tiles_geojson):
        geom = _ee.Geometry(geojson)
        features.append(_ee.Feature(geom, {"_idx": i}))
    return _ee.FeatureCollection(features)


def _get_s2_image(field_geom: Any, date_str: str) -> Any | None:
    """Строит S2 image для даты (exact или 3-day median). Возвращает None если нет сцен."""
    _ee = _ensure_ee()
    day_end = _ee.Date(date_str).advance(1, "day")
    try:
        coll = (
            _ee.ImageCollection("COPERNICUS/S2_SR_HARMONIZED")
            .filterBounds(field_geom)
            .filterDate(date_str, day_end.format("yyyy-MM-dd"))
            .filter(_ee.Filter.lt("CLOUDY_PIXEL_PERCENTAGE", 80))
        )
        if coll.size().getInfo() > 0:
            return _ee.Image(coll.first())
    except Exception as e:
        logger.warning("S2 exact date %s failed: %s", date_str, e)
    try:
        window_start = _ee.Date(date_str).advance(-2, "day")
        coll = (
            _ee.ImageCollection("COPERNICUS/S2_SR_HARMONIZED")
            .filterBounds(field_geom)
            .filterDate(window_start, day_end)
            .filter(_ee.Filter.lt("CLOUDY_PIXEL_PERCENTAGE", 80))
        )
        if coll.size().getInfo() > 0:
            return coll.median()
        logger.info("S2: no scenes in 3-day window for %s", date_str)
    except Exception as e:
        logger.warning("S2 window for %s failed: %s", date_str, e)
    return None


def _get_s1_image(field_geom: Any, date_str: str) -> Any | None:
    """Строит S1 VV/VH image (7-day mean). DESCENDING, fallback ASCENDING, fallback any."""
    _ee = _ensure_ee()
    start = _ee.Date(date_str).advance(-6, "day")
    end = _ee.Date(date_str).advance(1, "day")
    base = (
        _ee.ImageCollection("COPERNICUS/S1_GRD")
        .filterBounds(field_geom)
        .filterDate(start, end)
        .filter(_ee.Filter.eq("instrumentMode", "IW"))
        .select(["VV", "VH"])
    )
    for orbit in ["DESCENDING", "ASCENDING", None]:
        try:
            coll = base.filter(_ee.Filter.eq("orbitProperties_pass", orbit)) if orbit else base
            n = coll.size().getInfo()
            if n > 0:
                if orbit is None:
                    logger.info("S1 %s: using %d scenes (any orbit)", date_str, n)
                return coll.mean()
        except Exception as e:
            logger.warning("S1 image for %s orbit=%s failed: %s", date_str, orbit, e)
    logger.info("S1: no scenes in 7-day window for %s", date_str)
    return None


def fetch_s2_batch(
    tile_fc: Any, field_geom: Any, date_str: str,
    scale: int = DEFAULT_SCALE,
) -> list[dict[str, Any]] | None:
    """S2 индексы + valid_pixel_ratio для всех тайлов за одну дату."""
    _ee = _ensure_ee()
    img = _get_s2_image(field_geom, date_str)
    if img is None:
        return None
    img = _get_s2_indices(img)
    try:
        result_fc = img.select(S2_BANDS).reduceRegions(
            collection=tile_fc, reducer=_ee.Reducer.mean(), scale=scale,
        )
        ndvi_masked = img.select("ndvi")
        ndvi_all = img.select("ndvi").unmask().rename("ndvi_all")
        counts_fc = ndvi_masked.addBands(ndvi_all).reduceRegions(
            collection=tile_fc, reducer=_ee.Reducer.count(), scale=scale,
        )
        features = result_fc.getInfo()["features"]
        count_features = counts_fc.getInfo()["features"]
        rows: list[dict[str, Any]] = []
        for i, feat in enumerate(features):
            props = feat.get("properties", {})
            row: dict[str, Any] = {}
            for b in S2_BANDS:
                v = _safe_get(props, b)
                row[b] = round(v, 2) if v is not None else None
            vpr = None
            if i < len(count_features):
                cp = count_features[i].get("properties", {})
                n_valid = _safe_get(cp, "ndvi") or 0
                n_all = _safe_get(cp, "ndvi_all") or 0
                if n_all > 0:
                    vpr = round(n_valid / n_all, 2)
            row["valid_pixel_ratio"] = vpr
            rows.append(row)
        return rows
    except Exception as e:
        logger.warning("S2 reduceRegions for %s failed: %s", date_str, e)
        return None


def fetch_s1_batch(
    tile_fc: Any, field_geom: Any, date_str: str,
    scale: int = 20,
) -> list[dict[str, Any]] | None:
    """S1 VV/VH для всех тайлов за одну дату. Один getInfo()."""
    _ee = _ensure_ee()
    img = _get_s1_image(field_geom, date_str)
    if img is None:
        return None
    try:
        result_fc = img.reduceRegions(
            collection=tile_fc, reducer=_ee.Reducer.mean(), scale=scale,
        )
        features = result_fc.getInfo()["features"]
        rows: list[dict[str, Any]] = []
        for feat in features:
            props = feat.get("properties", {})
            vv = _safe_get(props, "VV")
            vh = _safe_get(props, "VH")
            rows.append({
                "vv": round(vv, 1) if vv is not None else None,
                "vh": round(vh, 1) if vh is not None else None,
            })
        return rows
    except Exception as e:
        logger.warning("S1 reduceRegions for %s failed: %s", date_str, e)
        return None


def fetch_era5_for_date(
    field_centroid: Any, date_str: str, max_pixels: int = MAX_PIXELS,
) -> dict[str, Any]:
    """Precip + temp за одну дату (один результат для всего поля)."""
    result: dict[str, Any] = {
        "precipitation_mm_7d": None, "precipitation_mm_3d": None,
        "precipitation_mm_30d": None, "dry_days": None,
        "temperature_c_mean": None,
    }
    precip = _get_precipitation_and_dry_days(field_centroid, date_str, max_pixels=max_pixels)
    if precip:
        for k in ["precipitation_mm_7d", "precipitation_mm_3d", "precipitation_mm_30d", "dry_days"]:
            if precip.get(k) is not None:
                result[k] = round(precip[k], 1) if isinstance(precip[k], float) else precip[k]
    temp = _get_temperature_for_date(field_centroid, date_str, max_pixels=max_pixels)
    if temp and temp.get("temperature_c_mean") is not None:
        result["temperature_c_mean"] = round(temp["temperature_c_mean"], 1)
    return result


def process_date_batch(
    tile_fc: Any,
    n_tiles: int,
    field_geom: Any,
    field_centroid: Any,
    date_str: str,
) -> list[dict[str, Any]]:
    """Обработать одну дату для всех тайлов. Вызывается из ThreadPoolExecutor."""
    era5 = fetch_era5_for_date(field_centroid, date_str)
    s2_rows = fetch_s2_batch(tile_fc, field_geom, date_str)
    s1_rows = fetch_s1_batch(tile_fc, field_geom, date_str)
    rows: list[dict[str, Any]] = []
    for i in range(n_tiles):
        row = dict(EMPTY_ROW)
        row.update(era5)
        if s2_rows and i < len(s2_rows):
            row.update(s2_rows[i])
        if s1_rows and i < len(s1_rows):
            row.update(s1_rows[i])
        rows.append(row)
    return rows


# ---------------------------------------------------------------------------
# Legacy per-tile API (backward compatibility)
# ---------------------------------------------------------------------------

def fetch_metrics_for_geometry_and_date(
    geometry_geojson: dict[str, Any],
    date_str: str,
    *,
    scale: int = DEFAULT_SCALE,
    max_pixels: int = MAX_PIXELS,
) -> dict[str, Any]:
    """
    Возвращает одну запись timeseries для данной геометрии и даты.
    Все ключи как в спецификации ответа (snake_case).
    """
    geom = _geometry_from_geojson(geometry_geojson)
    out = {
        "ndvi": None,
        "ndmi": None,
        "ndre": None,
        "gndvi": None,
        "msavi": None,
        "vv": None,
        "vh": None,
        "precipitation_mm_7d": None,
        "precipitation_mm_3d": None,
        "precipitation_mm_30d": None,
        "temperature_c_mean": None,
        "valid_pixel_ratio": None,
        "dry_days": None,
        "nbr2": None,
        "bare_soil_index": None,
    }
    s2 = _get_s2_for_date(geom, date_str, scale=scale, max_pixels=max_pixels)
    if s2:
        for k in ["ndvi", "ndmi", "ndre", "gndvi", "msavi", "nbr2", "bare_soil_index", "valid_pixel_ratio"]:
            if k in s2 and s2[k] is not None:
                out[k] = round(s2[k], 2) if isinstance(s2[k], float) else s2[k]
    s1 = _get_s1_for_date(geom, date_str, scale=20, max_pixels=max_pixels)
    if s1:
        if s1.get("vv") is not None:
            out["vv"] = round(s1["vv"], 1)
        if s1.get("vh") is not None:
            out["vh"] = round(s1["vh"], 1)
    precip = _get_precipitation_and_dry_days(geom, date_str, scale=5566, max_pixels=max_pixels)
    if precip:
        for k in ["precipitation_mm_7d", "precipitation_mm_3d", "precipitation_mm_30d", "dry_days"]:
            if k in precip and precip[k] is not None:
                out[k] = round(precip[k], 1) if isinstance(precip[k], float) else precip[k]
    temp = _get_temperature_for_date(geom, date_str, scale=11132, max_pixels=max_pixels)
    if temp and temp.get("temperature_c_mean") is not None:
        out["temperature_c_mean"] = round(temp["temperature_c_mean"], 1)
    return out
