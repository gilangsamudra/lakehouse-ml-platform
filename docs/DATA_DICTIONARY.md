# Data Dictionary — lakehouse-ml-platform

Derived from the DDL and write paths in `scripts/ingest.py`, `scripts/conform.py`,
`scripts/features.py`, `scripts/score.py` and `deploy/postgres/init/01-databases.sql`.
Types are the Trino/Postgres types actually declared. Iceberg tables declare **no NOT NULL
constraints**, so every Iceberg column is nullable; the Postgres serving table has two explicit
constraints, noted below.

## Storage at a glance

| Table | Engine | Grain | Idempotency / rebuild |
|---|---|---|---|
| `lake.bronze.hn_comments` | Trino -> Iceberg (SeaweedFS) | one HN comment | MERGE on `_hash`, insert-only |
| `lake.silver.job_postings` | Trino -> Iceberg | one deduped posting | MERGE on `_hash`, insert-only |
| `lake.gold.job_market_daily` | Trino -> Iceberg | one posting day | DROP/CREATE/INSERT |
| `lake.gold.training_set` | Trino -> Iceberg | one labelled posting | DROP/CREATE/INSERT |
| `lake.gold.train_reference` | Trino -> Iceberg | one silver posting | DROP/CREATE/INSERT |
| `lake.gold.scores` | Trino -> Iceberg | one scored posting | DROP/CREATE/INSERT |
| `serving.postings_worklist` | Postgres `lakehouse` | one worklist entry (max 200) | TRUNCATE/INSERT |
| `lake.bronze.apple_price_raw` | Trino -> Iceberg | one SKU per day | MERGE on `_hash`, insert-only |
| `lake.silver.apple_skus` | Trino -> Iceberg | one SKU | MERGE **upsert** on `sku` |
| `lake.silver.apple_price_observations` | Trino -> Iceberg | one SKU per day | MERGE on `_hash`, insert-only |
| `lake.gold.apple_stg_prices` | Trino -> Iceberg (view) | one observation | view (no data copied) |
| `lake.gold.apple_price_daily` | Trino -> Iceberg | one `(sku, price_date)` | dbt table rebuild |
| `lake.gold.apple_price_features` | Trino -> Iceberg | one `(sku, price_date)` | dbt table rebuild |
| `lake.gold.apple_price_latest` | Trino -> Iceberg | one SKU | dbt table rebuild |

Raw payloads (not a table): `s3://lake/bronze/hn_hiring/dt=<date>/story_<story_id>.json`,
written verbatim by ingest; and `s3://lake/bronze/apple_prices/dt=<date>/family=<slug>/config.json`
plus `s3://lake/bronze/apple_prices/dt=<date>/family=<slug>/sku=<sku>.json`, written verbatim by
`scripts/apple_ingest.py`.

---

## 1. `lake.bronze.hn_comments`

Raw HN comments flattened from the story tree. Append-only: ingest never updates or deletes.

Key: `_hash` (logical idempotency key; not a declared constraint).

| Column | Type | Null | Meaning |
|---|---|---|---|
| `id` | varchar | yes | Hacker News comment id, stringified |
| `author` | varchar | yes | HN username of the commenter |
| `created_at` | varchar | yes | Algolia ISO-8601 timestamp, kept verbatim (UTC) |
| `text` | varchar | yes | Raw comment body, HTML-ish, verbatim |
| `parent_id` | varchar | yes | Parent comment id; the story id for top-level posting comments |
| `story_id` | varchar | yes | HN story id (objectID) of the hiring thread |
| `story_title` | varchar | yes | Story title as returned by Algolia |
| `story_created_at` | varchar | yes | Story creation timestamp, verbatim |
| `is_reply` | boolean | yes | True when `parent_id != story_id`; top-level postings are false |
| `_hash` | varchar | yes | `sha1("<id>|<created_at>|<text>")`; idempotency key |
| `_ingested_at` | varchar | yes | UTC ISO-8601 with `Z`, set at ingest time |
| `_run_id` | varchar | yes | Kestra execution id, or `manual` outside Kestra |

Units: none; timestamps are strings in UTC.

---

## 2. `lake.silver.job_postings`

Cleaned and regex-parsed postings. One row per distinct `_hash`; unparsed fields are NULL.

Key: `_hash` (logical); `posting_id` carries the bronze comment id.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `posting_id` | varchar | yes | Bronze comment id of the posting |
| `company` | varchar | yes | Parsed company name (max 80 chars by rule) |
| `role_title` | varchar | yes | Parsed role/title (2-80 chars by rule) |
| `location` | varchar | yes | Parsed location text (max 60 chars) |
| `remote` | boolean | yes | True when a remote keyword matches and no on-site negation matches |
| `salary_text` | varchar | yes | Salary span exactly as matched in the text |
| `salary_min` | double | yes | Annual lower bound, in `currency` units |
| `salary_max` | double | yes | Annual upper bound, in `currency` units |
| `salary_mid` | double | yes | Annual midpoint `(min+max)/2`; NULL unless the whole range parses |
| `currency` | varchar | yes | ISO code inferred from the span or first 120 chars (`USD`, `EUR`, `GBP`, `CHF`, `SEK`, `NOK`, `CAD`, `AUD`) |
| `posted_at` | varchar | yes | Posting date `yyyy-mm-dd`, first 10 chars of `created_at` |
| `source_story_id` | varchar | yes | Originating story id |
| `company_bucket` | varchar | yes | Normalized company key (lowercased, noise stripped) |
| `role_bucket` | varchar | yes | Enumerated role bucket (values below) |
| `location_bucket` | varchar | yes | First comma segment of location, lowercased |
| `is_reply` | boolean | yes | Copied from bronze |
| `_hash` | varchar | yes | Idempotency key copied from bronze |
| `_run_id` | varchar | yes | Run identifier |
| `_conformed_at` | varchar | yes | UTC ISO-8601 with `Z`, set at conform time |

`role_bucket` values: `data-ml`, `data-eng`, `qa`, `infra`, `security`, `product`, `design`,
`marketing`, `sales`, `support`, `swe-frontend`, `swe-mobile`, `swe-backend`, `analytics`, `other`.

Units: salaries are annual amounts; currency varies and must be read with `currency`.

---

## 3. `lake.gold.job_market_daily`

Daily market aggregates rebuilt wholesale from silver.

Key: `posting_day` (logical). One row per distinct `posted_at`.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `posting_day` | varchar | yes | Posting date `yyyy-mm-dd`; `unknown` when silver had no date |
| `postings` | bigint | yes | Number of silver postings that day |
| `postings_with_salary` | bigint | yes | Count with a parsed `salary_mid` |
| `remote_share` | double | yes | Fraction remote, 0..1, rounded to 4 dp |
| `top_locations` | map(varchar,bigint) | yes | Up to 10 location buckets -> counts; missing bucket stored as `unknown` |
| `role_mix` | map(varchar,bigint) | yes | Up to 10 role buckets -> counts; missing bucket stored as `other` |
| `as_of` | varchar | yes | Build date `yyyy-mm-dd` |

Units: counts and a 0..1 share. The map values are counts, not percentages.

---

## 4. `lake.gold.training_set`

Labelled training population: silver rows with a parsed salary midpoint, stamped with the run.

Key: `posting_id` (logical; not enforced). Only rows with `salary_mid` non-null.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `as_of` | varchar | yes | Dataset build date `yyyy-mm-dd` |
| `run_id` | varchar | yes | Run identifier that built this snapshot |
| `posting_id` | varchar | yes | Silver posting id |
| `company_bucket` | varchar | yes | Model feature; `unknown` when absent |
| `role_bucket` | varchar | yes | Model feature; `other` when absent |
| `location_bucket` | varchar | yes | Model feature; `unknown` when absent |
| `remote` | boolean | yes | Model feature |
| `posted_at` | varchar | yes | Posting date `yyyy-mm-dd` |
| `salary_mid` | double | yes | Regression target, annual, in `currency` |
| `currency` | varchar | yes | Currency of `salary_mid` |

Units: money is annual and currency-specific; no FX normalization is applied.

---

## 5. `lake.gold.train_reference`

Frozen drift reference: one row per silver posting, with the classifier target. Rebuilt at
features time from the *whole* silver population (not the labelled subset).

Key: none declared; logically one row per silver `posting_id`, but `posting_id` is intentionally
not stored (the reference carries only feature columns plus `target`).

| Column | Type | Null | Meaning |
|---|---|---|---|
| `as_of` | varchar | yes | Build date `yyyy-mm-dd` |
| `run_id` | varchar | yes | Run identifier |
| `company_bucket` | varchar | yes | Feature; `unknown` when absent |
| `role_bucket` | varchar | yes | Feature; `other` when absent |
| `location_bucket` | varchar | yes | Feature; `unknown` when absent |
| `remote` | boolean | yes | Feature |
| `target` | double | yes | 1.0 when the posting disclosed a parseable salary, else 0.0 |

Units: `target` is a label, not a probability.

---

## 6. `lake.gold.scores`

Champion-model output for the scored population, rebuilt each score run.

Key: `posting_id` (logical). Classifier mode scores every silver row; regression mode scores only
rows whose `salary_mid` was NULL.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `posting_id` | varchar | yes | Silver posting id |
| `prediction` | double | yes | Classifier: P(discloses salary), 0..1. Regression: predicted annual salary in model units |
| `mode` | varchar | yes | `classifier` or `regression` |
| `model_version` | varchar | yes | MLflow model version resolved through the `champion` alias |
| `scored_at` | varchar | yes | UTC ISO-8601 with `Z` |

Units: model-dependent; see `mode`.

---

## 7. `serving.postings_worklist` (Postgres, database `lakehouse`, schema `serving`)

Small, rebuildable consumer copy: the top 200 scored postings. Created and truncated by
`scripts/score.py`.

Key: `posting_id` PRIMARY KEY. `built_at` NOT NULL with default `now()`. All other columns nullable.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `posting_id` | varchar | no (PK) | Silver posting id |
| `company` | varchar | yes | Parsed company (may be NULL — parse coverage is thin) |
| `role_title` | varchar | yes | Parsed role |
| `location` | varchar | yes | Parsed location |
| `remote` | boolean | yes | Remote flag |
| `salary_mid` | double precision | yes | Parsed annual midpoint, if any |
| `posted_at` | varchar | yes | Posting date `yyyy-mm-dd` |
| `prediction` | double precision | yes | Champion score (probability or salary, per model mode) |
| `model_version` | varchar | yes | MLflow version used to build the worklist |
| `source_snapshot` | varchar | yes | Source label, e.g. `lake.silver.job_postings@as_of=<date>` |
| `built_at` | timestamptz | no (default now()) | Rebuild timestamp |

Units: `prediction` is unitless probability in classifier mode and annual money in regression
mode; `salary_mid` is annual in its original currency.

---

## 8. `lake.bronze.apple_price_raw`

Raw iBox Apple desktop SKU observations. Append-only; one row per SKU per day.

Key: `_hash` = `sha1("<sku>|<price_idr>|<availability>|<observed_date>")` — a same-day rerun
merges nothing.

| Column | Type | Null | Meaning |
|---|---|---|---|
| `observed_at` | varchar | yes | UTC ISO-8601 with `Z`, ingest timestamp |
| `dt` | varchar | yes | Partition date `yyyy-mm-dd` (the `observed_date`) |
| `family_slug` | varchar | yes | iBox family slug (`mac-mini-m6`, `mac-mini-m5-pro`, `mac-studio`) |
| `sku` | varchar | yes | iBox SKU (e.g. `8100306561`) |
| `url` | varchar | yes | Per-SKU page URL |
| `http_status` | integer | yes | HTTP status of the per-SKU fetch |
| `price_idr` | bigint | yes | Listed retail price in IDR (family `min_price` fallback for a configurable SKU) |
| `availability` | varchar | yes | `in_stock` / `out_of_stock` / `preorder` / `unknown` (from JSON-LD) |
| `product_name` | varchar | yes | Per-SKU config name (e.g. `Mac mini: Apple M6 chip …`); null for a configurable SKU |
| `config_label` | varchar | yes | `16GB/256GB/Silver` style label derived from the family attribute block |
| `payload_json` | varchar | yes | Raw `productSimpleResult.data` JSON, verbatim |
| `_hash` | varchar | yes | Idempotency key (above) |
| `_ingested_at` | varchar | yes | UTC ISO-8601 with `Z` |
| `_run_id` | varchar | yes | Kestra execution id or `manual` |

Units: `price_idr` is IDR; `availability` is the enumerated lane status.

---

## 9. `lake.silver.apple_skus`

One row per SKU, upserted on `sku`. Config parsed from `product_name` first, then the family
`variants[].attribute[]` block (read from the raw S3 `config.json`). `connectivity` comes only
from the attribute block.

Key: `sku` (logical; the MERGE upserts on it).

| Column | Type | Null | Meaning |
|---|---|---|---|
| `sku` | varchar | yes | iBox SKU (natural key) |
| `family_slug` | varchar | yes | iBox family slug |
| `product_line` | varchar | yes | `mac_mini` or `mac_studio` |
| `chip` | varchar | yes | `M6`, `M5 Pro`, `M4 Max`, `M3 Ultra`, … |
| `cpu_cores` | integer | yes | CPU core count |
| `gpu_cores` | integer | yes | GPU core count |
| `ram_gb` | integer | yes | RAM in GB |
| `ssd_gb` | integer | yes | Storage in GB (1 TB -> 1024) |
| `color` | varchar | yes | Colour name (`Silver`) |
| `connectivity` | varchar | yes | `Wi-Fi` or `Wi-Fi + Ethernet` |
| `url` | varchar | yes | Per-SKU page URL (latest observed) |
| `launch_price_idr` | bigint | yes | First observed price |
| `first_seen_at` | varchar | yes | Earliest observation date `yyyy-mm-dd` |
| `last_seen_at` | varchar | yes | Latest observation date `yyyy-mm-dd` |
| `is_active` | boolean | yes | True when still in the current catalogue |

Units: `ram_gb`/`ssd_gb` in GB; `launch_price_idr` in IDR.

---

## 10. `lake.silver.apple_price_observations`

One row per SKU per day, insert-only, MERGE on `_hash` (reuses the bronze `_hash`, so it is
idempotent with bronze).

| Column | Type | Null | Meaning |
|---|---|---|---|
| `observed_at` | varchar | yes | UTC ISO-8601 with `Z` (from bronze) |
| `observed_date` | varchar | yes | Observation calendar day `yyyy-mm-dd` (bronze `dt`) |
| `sku` | varchar | yes | iBox SKU |
| `price_idr` | bigint | yes | Listed retail price in IDR |
| `availability` | varchar | yes | `in_stock` / `out_of_stock` / `preorder` / `unknown` |
| `is_promo` | boolean | yes | True when `special_price < price` |
| `source` | varchar | yes | `ibox` |
| `_hash` | varchar | yes | Bronze idempotency key |
| `_ingested_at` | varchar | yes | UTC ISO-8601 with `Z`, conform time |
| `_run_id` | varchar | yes | Conform run id |

---

## 11. `lake.gold.apple_stg_prices` (view)

Typed projection of `apple_price_observations` joined to `apple_skus`. No data is copied.

---

## 12. `lake.gold.apple_price_daily`

One row per `(sku, price_date)`; the last observation of the day wins.

Key: `(sku, price_date)` (logical; guarded by a singular uniqueness test).

| Column | Type | Null | Meaning |
|---|---|---|---|
| `sku` | varchar | yes | iBox SKU |
| `price_date` | varchar | yes | Observation day `yyyy-mm-dd` |
| `price_idr` | bigint | yes | Listed retail price in IDR |
| `availability` | varchar | yes | `in_stock` / `out_of_stock` / `preorder` / `unknown` |
| `is_promo` | boolean | yes | True when the day's price was a promo price |

`lake.gold.apple_price_features` adds `ma_7`, `ma_30`, `pct_change_1d/7d/30d`, `rolling_min_30`,
`rolling_max_30`, `zscore_30`, `days_since_min` at the same grain.

---

## 13. `lake.gold.apple_price_latest`

One row per SKU: latest price/availability, launch comparison, min/max to date, days observed
and per-product-line price rank (cheapest = 1).

Key: `sku` (unique).

| Column | Type | Null | Meaning |
|---|---|---|---|
| `sku` | varchar | yes | iBox SKU |
| `product_line` | varchar | yes | `mac_mini` / `mac_studio` |
| `chip` | varchar | yes | Chip generation |
| `ram_gb` | integer | yes | RAM in GB |
| `ssd_gb` | integer | yes | Storage in GB |
| `color` | varchar | yes | Colour name |
| `price_idr` | bigint | yes | Latest price in IDR |
| `availability` | varchar | yes | Latest availability |
| `launch_price_idr` | bigint | yes | First observed price |
| `pct_vs_launch` | double | yes | % change of latest price vs launch price |
| `min_price_to_date` | bigint | yes | Lowest price observed |
| `max_price_to_date` | bigint | yes | Highest price observed |
| `days_observed` | bigint | yes | Distinct observation days |
| `price_rank_in_family` | bigint | yes | 1 = cheapest current price in the product line |
| `is_cheapest_in_family` | boolean | yes | True when `price_rank_in_family = 1` |
| `last_observed_at` | varchar | yes | UTC ISO-8601 with `Z` of the latest observation |

---

## Identifiers and timestamps

- `run_id` / `_run_id`: the Kestra execution id when orchestrated, otherwise the `RUN_ID`
  environment value or `manual`.
- `as_of`: the date the snapshot was built (`yyyy-mm-dd`), not a source date.
- `posted_at` / `posting_day`: the source posting date, not the ingest date.
- `dt`: the ingest partition label for the raw S3 prefix and the gate artifact.
