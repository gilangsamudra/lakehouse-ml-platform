# Food × weather lane (`project01.food_weather`)

Does rainfall anomaly in Indonesian production regions **lead** staple-food price moves, and by
how many weeks? Which commodities are most weather-sensitive?

Fourth medallion lane, same pattern as job_market / apple / tech: Python owns ingest + conform,
dbt owns the SQL-shaped gold lead-lag analysis, Kestra schedules, Superset charts.

```
PIHPS (Bank Indonesia)  ──food_ingest.py──>  lake.bronze.food_prices_raw      (MERGE on _hash)
Open-Meteo archive+fc  ──food_ingest.py──>  lake.bronze.weather_raw          (MERGE on _hash)
                 └─────food_conform.py───>  lake.silver.food_prices_daily / weather_daily
                 └─────dbt build────────>  lake.gold.food_*                  (lead-lag + summary)
```

## Sources

- **PIHPS prices** — `https://www.bi.go.id/hargapangan`. Headless, no key: GET the page with a
  browser User-Agent + cookie jar, capture the hidden `temp_id` GUID, then for each commodity
  `GET .../Home/GetChartData?tempId=<guid>&comName=<name>&_=<rand>`. The response is
  `{"data":[{"date","name","denomination","nominal",...}]}`.
- **Open-Meteo** — archive API (`archive-api.open-meteo.com/v1/archive`) for history and the
  forecast API (`api.open-meteo.com/v1/forecast`) for today + 7 forward fill. Free, no key.

### The hard limit (do not fake it)

The PIHPS `GetChartData` endpoint ignores `startDate`, `endDate` and `periode`, and returns a
**rolling window of the latest ~6–8 trading days** — not the calendar month to date. Observed:
on 8 Dec 2026 it served 1–8 Dec (6 points); on 9 Dec it served 2–9 Dec (6 points), i.e. the
window slides forward. History is therefore **accumulated forward by the daily flow** — the price
series starts empty and grows one trading day at a time — and a missed day is only recoverable
while it is still inside that window (about a week); after that it is gone. There is no synthetic backfill and no
interpolated history sold as observed. On day one the gold `food_weather_summary` correctly
reports `insufficient_history` for every commodity (2 weeks of history < 12).

## Commodities and regions (config edits)

Both live in `scripts/food_common.py`.

- **COMMODITIES** — the exact `com_name` values the endpoint expects. Two spec names were
  corrected against the live site (8 Dec 2026): `Daging Ayam Ras` → `Daging Ayam Ras Segar`, and
  `Cabai Merah Keriting` carries a **trailing space** in the site's `com_name` (the query must
  send it; the echoed name is trimmed). `Kedelai Biji Kering` is no longer listed at all and was
  replaced by `Bawang Putih Ukuran Sedang` to keep ten staples.
- **REGIONS** — fixed production-centre coordinates: Brebes, Karawang, Ngawi, Malang,
  Deli Serdang, Makassar.

## Table grains

| Layer | Table | Grain |
|---|---|---|
| bronze | `food_prices_raw` | one row per (commodity, day); `price_nominal double`, `denomination`, `source`, `payload_json`, `_hash` |
| bronze | `weather_raw` | one row per (region, day); `precip_mm/tmax_c/tmin_c double`, `lat/lon`, `source`, `_hash` |
| silver | `food_prices_daily` | (price_date, commodity) → `price_idr_per_kg` |
| silver | `weather_daily` | (weather_date, region) → `precip_mm, tmax_c, tmin_c` |
| gold | `food_prices_daily` | (commodity, price_date) + `d7`, `d30`, `pct_change_7d` |
| gold | `weather_region_daily` | (region, weather_date) + `precip_30d_sum`, `precip_anomaly_pct`, `dry_days_30` |
| gold | `food_weather_leadlag` | (commodity, region, lag_weeks 0..12) → `corr`, `n_obs`, `best_lag` |
| gold | `food_weather_summary` | one row per commodity → strongest region, best lag, `corr`, `direction`, `weeks_of_history`, `status` |

`price_idr_per_kg` carries the reported `nominal` straight through; the reported unit
(`kg` / `liter` / `butir`) is preserved in `bronze.food_prices_raw.denomination`, not collapsed.

## Running each stage

```bash
# ingest (prices = current MTD; weather = recent 45d archive + 7d forecast)
bash deploy/run_stage.sh food_ingest --report-out /app/artifacts/food_ingest.json

# one-off 3-year weather backfill (paginated by month) — feeds the anomaly baseline
bash deploy/run_stage.sh food_ingest --weather-backfill --report-out /app/artifacts/food_ingest_backfill.json

# conform (rebuilds the two silver tables)
bash deploy/run_stage.sh food_conform --report-out /app/artifacts/food_conform.json

# dbt (prod writes lake.gold; DBT_TARGET=dev writes lake.gold_dev)
bash deploy/run_stage.sh dbt

# Superset dashboard food-weather (idempotent)
python scripts/setup_superset_food.py
```

Kestra: flow `food_weather_pipeline` (namespace `project01.food_weather`), daily 12:00
Asia/Jakarta: ingest → conform → `dbt build --target prod`. The trigger sits at noon because
PIHPS publishes mid-morning: a 06:30 run found nothing new while the API already served the day's
price by 10:50.

## Known pitfalls

- **MSYS path conversion** — on the Windows host, run the stages with
  `MSYS_NO_PATHCONV=1 MSYS2_ARG_CONV_EXCL='*'` or the `python /app/scripts/...` path is mangled.
- **Forward fill vs observation** — the forecast provides days beyond the last archive day; those
  are predictions and are kept as forward fill. The bronze `_hash = sha1(region|day)` means an
  archive point for a day wins over a forecast point for the same day within a run, but a
  forecast value is **not** retroactively overwritten by the archive on a later run (the MERGE is
  WHEN-NOT-MATCHED). This is a deliberate simplification of the forward-fill approach.
- **`insufficient_history` is expected on day one** — the price series is ~1 week old; the
  lead-lag needs 12+ overlapping weeks before any correlation is meaningful. Do not "fix" this
  by backfilling prices.

## Adding a commodity or region

Edit `scripts/food_common.py` (`COMMODITIES` / `REGIONS`) and re-run ingest; bronze MERGEs the
new rows idempotently. A commodity the endpoint does not recognise returns an empty `data[]` and
is recorded in the ingest report as 0 points (not a failure) — verify the exact `com_name` on
the hargapangan page before assuming it is delisted.
