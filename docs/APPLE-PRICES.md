# Apple price time-series lane (`apple_prices`)

A daily price time-series for Apple **desktop** hardware (Mac mini and Mac Studio) sold in
Indonesia by the official reseller **iBox**, modelled medallion-style in the existing lakehouse
so it can be charted in Superset and queried in Trino.

Owner lane: `project01.apple_prices` (sibling to `project01.job_market`). This lane never
touches the job_market tables.

Scope: every listed Mac mini / Mac Studio configuration, across chip generations. Out of
scope: laptops, phones, third-party marketplaces, buying automation.

## Architecture

```
iBox pages ──apple_ingest.py──> s3://lake/bronze/apple_prices/dt=/family=/sku=*.json
                              └> lake.bronze.apple_price_raw      (Iceberg, MERGE on _hash)
       └────apple_conform.py──> lake.silver.apple_skus           (upsert dimension)
                              └> lake.silver.apple_price_observations (insert-only, MERGE on _hash)
       └────dbt build ────────> lake.gold.apple_*  (gold for Superset/Trino)
```

The generic helpers (`s3_client`, `create_table`, `merge_rows`, `table_types`, `trino_execute`,
`trino_query`, `ensure_schemas`, `sha1`, `sql_str`, `run_id`, `as_of`) are reused from
`scripts/common.py`. Apple-specific parsing + the typed `upsert_rows` live in
`scripts/apple_common.py`.

## Source contract

Two iBox page types (Next.js):

**A. Family page** — `https://ibox.co.id/product/<family_slug>` (e.g. `mac-mini-m6`,
`mac-mini-m5-pro`, `mac-studio`). The embedded `__NEXT_DATA__` carries
`props.pageProps.productConfigResult.data`:
- `name`, `price`, `min_price`, `max_price`, `sku_parent`
- `variants[]` — each has `sku` and `attribute[]` with `attribute_label` in
  {Konektivitas, Warna, Penyimpanan, Memori, Prosesor} and `value`. Variants carry **no price**.

**B. Per-SKU page** — `https://ibox.co.id/product/<family_slug>-s<sku>`. Embedded
`props.pageProps.productSimpleResult.data`: `name`, `sku`, `price` (IDR integer),
`special_price`, `is_preorder`, `stock_status`. The same page carries a schema.org JSON-LD
`Product` whose `offers.availability` URL is the availability source.

**Critical notes (verified 8 Dec 2026):**
- `quantity_and_stock_status` is `0` even when a unit is on sale — it is ignored.
- Availability comes from the JSON-LD `availability` URL (`…/InStock`, `…/OutOfStock`,
  `…/PreOrder`) mapped to `in_stock` / `out_of_stock` / `preorder` / `unknown`.
- The current JSON-LD `offers` object carries `priceCurrency` and `availability` but **not** a
  numeric `price`; `price_idr` is therefore read from `productSimpleResult.data.price`.
- One SKU (Mac Studio M3 Ultra, `8100122219`) has **no** `productSimpleResult` on its per-SKU
  page (it is a configurable product). Its price falls back to the family `min_price`/`price`,
  and its config is parsed from the family `variants[].attribute[]` block.

**Discovery** — category page `https://ibox.co.id/pages/lihat-semua-mac-757` lists product
cards. Its product `url_key`s live inside badge JSON strings (e.g. `"/product/mac-mini-m6"`),
not plain `<a href>`; ingest scans `__NEXT_DATA__` for `/product/<slug>` strings, strips any
`-s<digits>` suffix and query string, keeps slugs matching `^mac-(mini|studio)`, and unions a
hardcoded fallback list (`mac-mini-m6`, `mac-mini-m5-pro`, `mac-studio`) so a layout change
cannot blind the lane.

**Politeness:** one request per family + one per SKU, browser `User-Agent`, 0.8–1.5 s sleep,
3 attempts with exponential backoff, 45 s timeout. Runs once a day, never per-minute.

## Table grains

| Table | Grain | Write | Key |
|---|---|---|---|
| `lake.bronze.apple_price_raw` | one SKU per day | MERGE (insert-only) | `_hash = sha1(sku\|price_idr\|availability\|observed_date)` |
| `lake.silver.apple_skus` | one SKU | MERGE **upsert** on `sku` | `sku` |
| `lake.silver.apple_price_observations` | one SKU per day | MERGE (insert-only) | `_hash` (reuses bronze `_hash`) |
| `lake.gold.apple_price_daily` | `(sku, price_date)` | dbt table rebuild | `(sku, price_date)` |
| `lake.gold.apple_price_features` | `(sku, price_date)` | dbt table rebuild | `(sku, price_date)` |
| `lake.gold.apple_price_latest` | one SKU | dbt table rebuild | `sku` |

`apple_stg_prices` is a **view** (typed projection of observations joined to the SKU
dimension); the other three gold models are **tables**.

### Bronze columns

`observed_at` (ISO-8601 UTC), `dt`, `family_slug`, `sku`, `url`, `http_status` (integer),
`price_idr` (bigint), `availability`, `product_name`, `config_label` (e.g. `16GB/256GB/Silver`),
`payload_json` (the raw `productSimpleResult.data` JSON, verbatim), `_hash`, `_ingested_at`,
`_run_id`.

### Silver columns

`apple_skus`: `sku, family_slug, product_line` (`mac_mini`|`mac_studio`), `chip`, `cpu_cores`,
`gpu_cores`, `ram_gb`, `ssd_gb`, `color`, `connectivity`, `url`, `launch_price_idr` (first
observed price), `first_seen_at`, `last_seen_at`, `is_active`.

`apple_price_observations`: `observed_at, observed_date, sku, price_idr, availability,
is_promo` (`special_price < price`), `source` (`'ibox'`), `_hash`, `_ingested_at`, `_run_id`.

### Gold columns

`apple_price_daily`: `sku, price_date, price_idr, availability, is_promo` (last observation of
the day wins via `row_number() over (partition by sku, observed_date order by observed_at desc)`).

`apple_price_features`: `sku, price_date, price_idr, ma_7, ma_30, pct_change_1d, pct_change_7d,
pct_change_30d, rolling_min_30, rolling_max_30, zscore_30, days_since_min`.

`apple_price_latest`: `sku, product_line, chip, ram_gb, ssd_gb, color, price_idr, availability,
launch_price_idr, pct_vs_launch, min_price_to_date, max_price_to_date, days_observed,
price_rank_in_family, is_cheapest_in_family, last_observed_at`.

## How to run each stage

All stages run in the `lakehouse-task:1.1.0` image via `deploy/run_stage.sh` (the same image
Kestra uses). On the Windows host the wrapper is bash/MSYS.

```bash
# 1. ingest (one row per SKU per day; idempotent on _hash)
bash deploy/run_stage.sh apple_ingest --report-out /app/artifacts/apple_ingest.json

# 2. conform (silver dimension + observations)
bash deploy/run_stage.sh apple_conform --report-out /app/artifacts/apple_conform.json
bash deploy/run_stage.sh apple_conform --rebuild --report-out /app/artifacts/apple_conform.json

# 3. dbt (dev writes gold_dev, prod writes gold)
DBT_TARGET=dev  bash deploy/run_stage.sh dbt
bash deploy/run_stage.sh dbt          # -> prod (gold)

# 4. Superset dashboard (idempotent)
python scripts/setup_superset_apple.py
python scripts/setup_superset_apple.py --check

# 5. Kestra flow (deploy + one run)
set -a; . ./.env; set +a
export KESTRA_USER="$KESTRA_ADMIN_USER" KESTRA_PASSWORD="$KESTRA_ADMIN_PASSWORD"
python scripts/deploy_flows.py --run --flow apple_price_pipeline
```

## How to add a family

1. Add the family slug to `FALLBACK_FAMILIES` in `scripts/apple_ingest.py` (or rely on
   discovery — the fallback list is the safety net).
2. Confirm the family page resolves and its `variants[].attribute[]` uses the same labels
   (Konektivitas/Warna/Penyimpanan/Memori/Prosesor). New chip names are picked up by the
   `M\d+( Pro|Max|Ultra)?` regex in `scripts/apple_common.py`.
3. No schema change is required — bronze/silver/gold are generic over SKUs.

## Known pitfalls

- **`quantity_and_stock_status` is 0 even for on-sale units** — never read it; read the
  JSON-LD `availability` URL instead.
- **Variants carry no price** — price must come from the per-SKU page (or the family
  `min_price` fallback for a configurable SKU).
- **Trino MERGE needs explicit casts** — `merge_rows`/`upsert_rows` in `common.py` /
  `apple_common.py` already cast to the table's declared types; do not hand-roll MERGE SQL.
- **`dbt` dev vs prod targets** — `dev` writes `lake.gold_dev`, `prod` writes `lake.gold`;
  never point the dev target at prod.
- **`Warna` is a hex swatch** (`#f0f2f2`) in the family attribute block — the colour name
  (`Silver`) is taken from `product_name`, with a small hex→name map as fallback.
- **Configurable SKU (M3 Ultra)** — its per-SKU page has no `productSimpleResult`; the price
  falls back to the family `min_price` and the config is parsed from the family `attribute[]`
  block (the reason conform reads the raw `config.json` from S3).
- **Windows host** — bash is MSYS; pass `C:/…` forward-slash paths to native tools, never `/tmp`.
