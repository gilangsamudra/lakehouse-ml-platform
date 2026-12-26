# Technical Specification (TSD) — lakehouse-ml-platform

Status: implemented first vertical slice. Grounded in `docker-compose.yml`,
`flows/job_market_pipeline_v2.yaml`, `scripts/*.py`, `trino/catalog/*/lake.properties`,
`deploy/*`, `verify/ACCEPTANCE.md`. Unbuilt items are marked **Planned**.

## 1. Architecture

```
                         host 127.0.0.1 (loopback only)
  ┌──────────────────────────────────────────────────────────────────────────────┐
  │  operator shell / python scripts / deploy_flows.py                            │
  │      │                                                                        │
  │      ▼                                                                        │
  │  lakehouse-kestra :8082 ──docker socket──► lakehouse-task:1.1.0 (sibling)     │
  │      │  (standalone server)                 six python stages                 │
  │      │                                           │                            │
  │      │  flows/project01.job_market.job_market_pipeline_v2                     │
  │      ▼                                           ▼ host.docker.internal        │
  │  lakehouse-postgres :5442 ◄── kestra/mlflow/superset/iceberg_catalog dbs      │
  │      ▲  state, metadata, catalog bookkeeping, serving.copy                    │
  │      │                                                                        │
  │  lakehouse-seaweedfs :9333/:9340/:8888/:8333/:8181                            │
  │      │  S3 gateway (bucket `lake`) + filer + master + Iceberg REST (unused)   │
  │      ▼                                                                        │
  │  lakehouse-trino :8090 ── Iceberg JDBC catalog ──► postgres:5432             │
  │      │        └── data files ──► seaweedfs:8333 (s3://lake/...)               │
  │      ▼                                                                        │
  │  lakehouse-mlflow :5002 ── backend postgres:5432/mlflow                       │
  │      │        └── artifacts s3://lake/mlflow                                  │
  │      ▼                                                                        │
  │  lakehouse-superset :8089 ── trino://admin@trino:8080/lake                    │
  └──────────────────────────────────────────────────────────────────────────────┘
```

Data path: source -> collect (Kestra) -> bronze -> silver -> gold -> train -> score -> monitor ->
Superset. The compose project is named `lakehouse`; every host bind is `127.0.0.1`.

## 2. Services

| Service | Image | Host port -> container | Purpose |
|---|---|---|---|
| lakehouse-postgres | `postgres:16-alpine` | 5442 -> 5432 | State/metadata: `kestra`, `mlflow`, `superset`, `iceberg_catalog`, `lakehouse` (serving) |
| seaweedfs | `chrislusf/seaweedfs:latest` | 9333 master, 9340 -> 8080 volume, 8888 filer, 8333 S3, 8181 Iceberg REST, 19333 peer | Object store and Iceberg data files |
| trino | `trinodb/trino:latest` (release 484) | 8090 -> 8080 | SQL engine over Iceberg |
| mlflow | `ghcr.io/mlflow/mlflow:v3.17.1` | 5002 -> 5000 | Tracking server + model registry + artifact proxy |
| kestra | `kestra/kestra:latest` | 8082 -> 8080 | Orchestrator (`server standalone`), basic auth, Docker task runner |
| superset | built `lakehouse-superset:4.1.2` | 8089 -> 8088 | BI dashboard over Trino |

Compose volumes: `lakehouse-pgdata`, `seaweedfs-data`, `kestra-storage`, `superset-home`.
Network: `lakehouse-net`. Restart policy: `unless-stopped` on every service. Healthchecks:
`pg_isready` (postgres), `wget cluster/status` (seaweedfs), `curl /v1/info` (trino),
`urllib /health` (mlflow), `curl :8081/health` (kestra, management port), `curl /health`
(superset).

## 3. Storage layout

### 3.1 Object store

- Endpoint: `http://seaweedfs:8333` inside the network, `http://127.0.0.1:8333` from the host,
  `http://host.docker.internal:8333` from task containers. Path-style access, region `us-east-1`.
- Bucket: `lake` (normal S3 bucket in JDBC mode).
- Raw payloads: `s3://lake/bronze/hn_hiring/dt=<date>/story_<story_id>.json`, written verbatim.
- Model artifacts: `s3://lake/mlflow/...` (MLflow `--artifacts-destination s3://lake/mlflow`).
- Gate copy target (supported, not passed by the flow): `s3://lake/artifacts/monitoring/dt=<date>/gate.json`.

### 3.2 Iceberg schemas and tables

Schemas `bronze`, `silver`, `gold` created by `common.ensure_schemas()` under catalog `lake`.

| Table | Grain | Written by | Rebuild |
|---|---|---|---|
| `lake.bronze.hn_comments` | one row per HN comment | ingest.py | append-only MERGE |
| `lake.silver.job_postings` | one row per deduped posting | conform.py | append-only MERGE |
| `lake.gold.job_market_daily` | one row per posting day | features.py | DROP/CREATE/INSERT |
| `lake.gold.training_set` | one row per labelled posting | features.py | DROP/CREATE/INSERT |
| `lake.gold.train_reference` | one row per silver posting | features.py | DROP/CREATE/INSERT |
| `lake.gold.scores` | one row per scored posting | score.py | DROP/CREATE/INSERT |

Column-level detail is in `docs/DATA_DICTIONARY.md`.

### 3.3 Postgres

Databases created on first boot by `deploy/postgres/init/01-databases.sql`: `kestra`, `mlflow`,
`superset`, `iceberg_catalog`, `lakehouse`. The only warehouse-facing table here is
`lakehouse.serving.postings_worklist` (schema `serving`, created by `score.py`), capped at 200
rows. All bronze/silver/gold rows live on SeaweedFS, never in Postgres.

### 3.4 Partitioning

No Iceberg partition transforms are declared in the DDL (`CREATE TABLE` carries columns only).
The raw bronze payload is partitioned by the S3 key prefix `dt=<date>`; gold tables carry an
`as_of` column and `job_market_daily` is keyed by `posting_day`. Iceberg partition evolution is
**Planned**.

## 4. Catalog

Shipped mode: **JDBC** (`CATALOG_MODE=jdbc`), properties in `trino/catalog/jdbc/lake.properties`.
Iceberg bookkeeping tables live in Postgres database `iceberg_catalog`
(`iceberg_tables`, `iceberg_namespace_properties`, created by `deploy/init_catalog.sql`), while
data files stay in `s3://lake/`. Trino mounts the Postgres JDBC driver into its iceberg plugin
directory because plugin classloaders are isolated.

The REST alternative (`trino/catalog/rest/lake.properties`, SeaweedFS `:8181`) was proven end to
end (CREATE SCHEMA/TABLE, INSERT, SELECT) but set aside: SeaweedFS serves the catalog only for an
S3 *table bucket*, and a table bucket locks the plain S3 API, breaking raw bronze PUTs. Switching
modes means changing `CATALOG_MODE` and recreating Trino; both property files are in the repo.
Rationale and consequences: `docs/ADR/ADR-001-iceberg-catalog.md`.

## 5. Stage data flow and interfaces

Each stage is a standalone argparse CLI (`scripts/<stage>.py`) and imports `scripts/common.py`.
Common environment (names only): `S3_ENDPOINT`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_REGION`,
`LAKE_BUCKET`, `TRINO_HOST`, `TRINO_PORT`, `TRINO_USER`, `TRINO_CATALOG`, `PG_HOST`, `PG_PORT`,
`PG_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `MLFLOW_TRACKING_URI`, `KESTRA_RUN_ID`, `RUN_ID`.
No values are reproduced here; they come from `.env`.

### 5.1 Ingest (`scripts/ingest.py --dt <date> --report-out <file>`)

- Calls `https://hn.algolia.com/api/v1/search_by_date?query=Ask HN: Who is hiring?&tags=story`
  and `.../items/<objectID>`.
- Writes the raw story JSON to `s3://lake/bronze/hn_hiring/dt=<dt>/story_<id>.json`.
- Depth-first flattens comments; `is_reply = parent_id != story_id`.
- Computes `_hash = sha1(id|created_at|text)`, dedupes within the run, MERGEs in chunks of 250 on
  `_hash` (`WHEN NOT MATCHED THEN INSERT`).
- Report: story id/title/created, raw path and bytes, comment rows, top-level count, merged rows.

### 5.2 Conform (`scripts/conform.py --report-out <file>`)

- Reads all bronze columns via Trino; dedupes on `_hash`.
- Cleans HTML entities/tags; parses company, role, location, remote, salary with documented regexes
  (see `conform.py` module docstring).
- Derives `company_bucket` (normalized company), `role_bucket` (enumerated regex buckets),
  `location_bucket` (first comma segment, lowercased).
- Inserts only hashes absent from silver, chunks of 200.
- Report includes `parse_coverage` per field; also prints a Kestra custom-output marker.

### 5.3 Features (`scripts/features.py --report-out <file>`)

- Reads silver and groups by `posted_at`; emits daily postings, postings with salary, remote
  share (4 dp), top-10 `top_locations` and `role_mix` maps.
- `training_set`: labelled rows only (`salary_mid` non-null), stamped `as_of` and `run_id`.
- `train_reference`: every silver row with `target` = 1.0 when labelled, 0.0 otherwise.
- Rebuilds all three gold tables wholesale.

### 5.4 Train (`scripts/train.py --report-out <file> [--model-out <pkl>]`)

- Mode: regression when labelled >= 150, else classifier over all silver rows.
- Features: `company_bucket`, `role_bucket`, `location_bucket`, `remote`; nulls filled `"unknown"`.
- Split: `GroupShuffleSplit` by `company_bucket`; below 5 groups it degrades to a random split
  and records `random(degraded,<5 groups)`.
- Model: sklearn `Pipeline(OrdinalEncoder, HistGradientBoosting{Regressor|Classifier})`.
- MLflow: experiment `hn_salary`; params, metrics (`holdout_mae`/`holdout_auc`, rows,
  holdout_rows), tags (`pipeline_mode`), `log_model(registered_model_name="hn_salary_model")` with
  `skops_trusted_types` for `TreePredictor`.
- Alias `champion` via `set_registered_model_alias` only when the holdout metric strictly beats
  the incumbent.

### 5.5 Score (`scripts/score.py --report-out <file>`)

- Resolves the alias through `MlflowClient`, then loads the model from
  `s3://lake/mlflow/<experiment_id>/models/<model_id>/artifacts` with boto3 credentials in the
  environment (the artifact proxy mishandles ranged GETs).
- Classifier scores all silver rows; regression scores only rows with no parsed salary.
- Rebuilds `lake.gold.scores` (posting_id, prediction, mode, model_version, scored_at).
- Reads Trino join of silver x scores, then TRUNCATE + INSERT into
  `serving.postings_worklist` (top 200 by prediction desc), stamping `built_at`, `model_version`,
  `source_snapshot`.

### 5.6 Monitor (`scripts/monitor.py --dt <date> --gate-out <file> [--s3-copy <key>]`)

- Reference: `gold.train_reference` (falls back to `training_set` if absent); current: silver.
- PSI for `remote`, `role_bucket`, `company_bucket`, `location_bucket` (share distributions) and
  `salary_mid` (5 quantile bins, requires >= 10 labelled rows each side).
- Regression mode: MAE of the champion on newly labelled silver rows; delta vs the training run's
  `holdout_mae`. Breach when `psi_max > 0.2` or `metric_delta > 0.2 * training_metric`.
- Writes `gate.json`; always exits 0. The optional S3 copy is implemented but not enabled by the
  flow.

### 5.7 Dashboard (`scripts/setup_superset.py`)

- Logs in, fetches CSRF, ensures database `lakehouse_trino` with
  `trino://admin@trino:8080/lake`, ensures datasets `gold.job_market_daily` and `gold.scores`,
  refreshes columns.
- Deletes and recreates four charts (postings per day, share disclosing salary, daily detail,
  mean champion score) and dashboard slug `job-market-lakehouse`. Idempotent by design.

## 6. Orchestration

Flow: `flows/job_market_pipeline_v2.yaml`, id `job_market_pipeline_v2`, namespace
`project01.job_market`, label `catalog_mode: jdbc`. Input `dt` (STRING, defaults to today).
Tasks in order: `conform`, `dbt_build`, `features_reference`, `train`, `score`, `monitor`, plus a
`dt` input task and an `alert_on_failure` error path; ingestion is run separately with
`deploy/run_stage.sh ingest`. Each Python task is an
`io.kestra.plugin.scripts.python.Commands` task with `containerImage: lakehouse-task:1.1.0`,
namespace files `scripts/**` plus `dbt/**`, the shared env block above, and a report file in
`outputFiles`.
This flow has **no `triggers:` block** — runs are manual (`deploy_flows.py --run` or the UI); the
other three lanes carry Asia/Jakarta schedule triggers. The `errors:` block logs an alert to the
Kestra URL; retries are **Planned**. Flow outputs are the report file URIs (the Commands plugin
does not reliably expose custom `outputs`).

Task containers are siblings launched through the mounted Docker socket. They reach the stack
through `host.docker.internal:<published host port>` with `--add-host` only for local runs;
Kestra's runner provides the host gateway. `scripts/deploy_flows.py` uploads the scripts (skipping
local tools `deploy_flows.py`, `verify_platform.py`, `setup_superset.py`), renders
`__PLACEHOLDER__` credentials at deploy time (Kestra's `envs` namespace is allowlist-filtered), and
optionally triggers and polls an execution.

`deploy/run_stage.sh <stage> ...` runs one stage in the same `lakehouse-task:1.1.0` image via
`docker run`, so a green local stage and a green Kestra task mean the same thing.

## 7. ML lifecycle

- Backend store: Postgres database `mlflow`; artifact destination `s3://lake/mlflow`; serving
  artifacts enabled. Model name `hn_salary_model`, experiment `hn_salary`, alias `champion`.
- The encoder and estimator ship as one `Pipeline`, removing training-serving skew.
- Registry source for an MLflow 3 LoggedModel is `models:/m-<id>`; scoring resolves the alias first
  (governance) and then reads the same bytes from the version's `s3://` path.
- Promotion is strictly better-metric only; the incumbent is read via
  `get_model_version_by_alias`. Ties keep the incumbent; there is no automatic rollback (**Planned**).
- Measured limitation: 44 salary-disclosed postings out of 292 provide the positive labels; the
  classifier trains on 292 rows with a 73-row holdout. AUC swings between 0.50 and 0.83 across
  versions (v8 latest 0.56, champion v6 0.83). The model is a lifecycle smoke test, not a
  production predictor.

## 8. Security

- Every published port is bound to `127.0.0.1`; nothing is exposed off-host.
- Secrets live in `.env` (git-ignored) and are injected by Compose; `.env.example` carries names and
  local-dev defaults only.
- Kestra runs as `root` and mounts the host Docker socket — a task container effectively has host
  Docker control. This is a deliberate local-dev trade-off, not a production posture.
- Kestra uses HTTP basic auth. Its `application.yml` contains a static encryption key/IV committed
  in the repo (local-dev only). Trino, MLflow and the S3 gateway have no user-level auth; they rely
  on loopback binding and the local network only.
- SeaweedFS S3 identities come from `deploy/seaweedfs/s3.json`; the committed file holds the same
  local-dev defaults documented in `.env.example`.
- `.env` is never printed or committed. Production TLS/SSO/secret management is **Planned**.

## 9. Non-functional requirements and failure modes

| NFR | Implementation | Note |
|---|---|---|
| Locality | 127.0.0.1 binds, `lakehouse-net` | No data leaves the host except Algolia calls |
| Reproducibility | pinned task image deps, pinned MLflow/Superset images | Trino/Kestra/SeaweedFS use `latest` tags |
| Idempotency | MERGE on `_hash`, wholesale gold rebuild, TRUNCATE serving | Reruns converge on the same counts |
| Availability | `restart: unless-stopped`, healthchecks | Single host, no HA (**Planned**) |
| Resource fit | Trino heap `-Xms2G -Xmx6G` via mounted `jvm.config` | Host runs other stacks concurrently |
| Observability | per-stage JSON reports, `artifacts/*.log`, Kestra task states | Metrics backend **Planned** |

Failure modes and handling:

| Failure | Symptom | Handling |
|---|---|---|
| Port 8080 collision | volume/Trino bind fails or hits Kestra | remapped to 9340 and 8090 |
| Missing JDBC catalog tables | `relation "iceberg_tables" does not exist` | apply `deploy/init_catalog.sql` |
| MLflow ranged GET | score hangs retrying chunks | resolve alias, load from `s3://` |
| Kestra `{{ envs.X }}` filter | `Unable to find S3_ACCESS_KEY` | render placeholders at deploy |
| `< 5` company groups | degraded random split | recorded in report; AUC at chance |
| Gate breach | `breach: true` in `gate.json` | run still SUCCESS by design |
| Docker daemon down | Kestra task launch failures | restart Docker Desktop; containers return |

## 10. Backup, retention, operations

Backup, restore, retention and disaster recovery are **Planned**. Current state: state is split
across two Docker volumes (`lakehouse-pgdata`, `seaweedfs-data`) plus `kestra-storage`; no
snapshot/export job exists. Operational procedures are in `docs/RUNBOOK.md`.

## 11. ADRs and FR traceability

- `docs/ADR/ADR-001-iceberg-catalog.md` — JDBC vs REST catalog.
- `docs/ADR/ADR-002-trino-kestra-single-node.md` — Trino + Kestra + one task image vs
  Spark/Airflow at this scale.
- FR mapping to sections of this document is in `docs/FSD.md` §8; acceptance mapping is in
  `docs/TEST_PLAN.md`.
