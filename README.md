# geo-worker-service

Сервис построения временных рядов по тайлам поля: получает задания через RabbitMQ (`field_id`, тайлы от tile-worker-service, диапазон дат), запрашивает метрики в **Google Earth Engine** и возвращает `{ field_id, timeseries: [...] }`. Используется тот же паттерн **inbox + outbox**, что и в tile-worker-service.

## Вход

JSON-сообщение в очередь `field.geo.main`:

- `field_id` / `fieldId` (int) — идентификатор поля
- `tiles` (array) — массив тайлов от tile-worker-service. В каждом элементе должны быть:
  - `tile_id` / `tileId` — идентификатор тайла
  - `geometry` или `tile_geom` — GeoJSON геометрия (Polygon) для запросов в GEE
- `from_date` / `fromDate`, `to_date` / `toDate` — границы периода в формате `YYYY-MM-DD`

В сообщении должны быть заданы `reply_to` и при необходимости `correlation_id`.

## Выход

В очередь `reply_to` уходит JSON:

```json
{
  "field_id": 123,
  "timeseries": [
    {
      "tile_id": "0:0",
      "date": "2025-06-01",
      "ndvi": 0.74,
      "ndmi": 0.31,
      "ndre": 0.27,
      "gndvi": 0.42,
      "msavi": 0.56,
      "vv": -11.2,
      "vh": -17.8,
      "precipitation_mm_7d": 3.4,
      "precipitation_mm_3d": 3.4,
      "precipitation_mm_30d": 3.4,
      "temperature_c_mean": 27.1,
      "valid_pixel_ratio": 0.91,
      "dry_days": 6,
      "nbr2": 0.08,
      "bare_soil_index": 0.41
    }
  ]
}
```

Метрики берутся из Google Earth Engine. Используются только датасеты с покрытием России (глобальные):

- **Sentinel-2** (COPERNICUS/S2_SR_HARMONIZED): NDVI, NDMI, NDRE, GNDVI, MSAVI, NBR2, bare_soil_index, valid_pixel_ratio
- **Sentinel-1** (COPERNICUS/S1_GRD): VV, VH (dB)
- **ERA5-Land** (ECMWF/ERA5_LAND/DAILY_AGGR): temperature_c_mean, осадки за 7/3/30 дней (total_precipitation_sum), dry_days

## Google Earth Engine: аутентификация

1. Установка: `pip install earthengine-api` (или через `uv sync` в проекте).
2. **Локально (интерактивно):**
   ```bash
   python -c "import ee; ee.Authenticate(); ee.Initialize(project='your-gcp-project')"
   ```
3. **В K8s (сервисный аккаунт в Secret):** ключ хранится в Kubernetes Secret `gee-credentials`, под монтирует его в `/secrets/gee/credentials.json`.

   **Вариант A — kubectl без SOPS** (файл ключа не коммитить):
   ```bash
   ./scripts/create-gee-secret.sh /path/to/gee-service-account.json [my-gcp-project]
   ```
   Опционально: `NAMESPACE=my-ns ./scripts/create-gee-secret.sh ...`

   **Вариант B — SOPS** (зашифрованный Secret можно хранить в репо):
   1. Установить [sops](https://github.com/getsops/sops) и [age](https://github.com/FiloSottile/age). Сгенерировать ключ: `age-keygen -o ~/.config/sops/age/keys.txt`.
   2. В `.sops.yaml` подставить свой age **публичный** ключ вместо `AGE_PUBLIC_KEY_PLACEHOLDER`.
   3. Создать зашифрованный манифест (JSON ключа не коммитить):
      ```bash
      ./scripts/create-gee-secret-sops.sh /path/to/gee-service-account.json [my-gcp-project]
      ```
      Появится `k8s/gee-credentials.secret.yaml` (зашифрован) — его можно коммитить.
   4. Перед деплоем или в CI применить Secret в кластер:
      ```bash
      ./scripts/apply-gee-secret-sops.sh
      ```
      Нужен приватный ключ age: `SOPS_AGE_KEY_FILE` или `~/.config/sops/age/keys.txt`.

## Структура проекта

```
├── main.py                 # Точка входа (geo-воркеры + outbox publisher)
├── storage/
│   ├── inbox.py
│   └── outbox.py
├── messaging/
│   └── consumer.py
├── timeseries/
│   ├── worker.py           # Обработка сообщения, цикл по тайлам и датам
│   ├── gee_metrics.py      # Запросы в GEE (Sentinel-2/1, CHIRPS, ERA5)
│   └── outbox_publisher.py
├── db/
│   └── schema.sql
├── .sops.yaml                 # конфиг SOPS (age) для k8s/*.secret.yaml
├── k8s/
│   └── geo-worker.yaml
│   └── gee-credentials.secret.yaml      # (опционально) зашифрованный Secret для GEE
│   └── gee-credentials.secret.yaml.example
├── scripts/
│   └── create-gee-secret.sh         # Secret в кластер из JSON (без SOPS)
│   └── create-gee-secret-sops.sh    # собрать + зашифровать Secret (SOPS)
│   └── apply-gee-secret-sops.sh     # применить зашифрованный Secret в кластер
└── README.md
```

## Запуск

Локально (нужны Postgres, RabbitMQ и настроенный GEE):

```bash
export DATABASE_URL="postgresql://postgres:secret@localhost:5432/mydb"
export RABBIT_URL="amqp://guest:guest@localhost:5672/"
uv sync
uv run python main.py
```

В K8s (Tilt и т.п.): образ `geo-worker-service`, манифесты в `k8s/`. **Сначала** создайте Secret с ключом GEE (см. выше: kubectl или SOPS), затем деплой — под монтирует ключ и использует его для `ee.Initialize()`.

## Очереди и обменники

- Обменник: `field.geo.exchange`, очередь: `field.geo.main`
- Retry: `field.geo.retry`, DLQ: `field.geo.dlq`, обменник DLX: `field.geo.dlx`

Схема БД — те же таблицы `inbox_messages` и `outbox_messages`, что и у tile-worker (можно общую БД).
