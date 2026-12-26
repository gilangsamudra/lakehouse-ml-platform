# Functional Specification (FSD) — lakehouse-ml-platform

Status: implemented first vertical slice (lane `project01.job_market`), verified 2026-11-07.
Sources: `docker-compose.yml`, `flows/job_market_pipeline_v2.yaml`, `scripts/*.py`,
`verify/ACCEPTANCE.md`, `artifacts/gate.json`. Anything not built is marked **Planned**.

## 1. Purpose and scope

The platform collects the newest Hacker News "Ask HN: Who is hiring?" thread, lands it verbatim in
a bronze layer, parses it into typed job postings in silver, derives market aggregates and a
training population in gold, trains and registers a salary-related model in MLflow, scores the
postings, publishes a small serving worklist in Postgres, and emits a drift/quality gate artifact.
Analysts read the gold tables through Trino from Superset.

Storage is SeaweedFS (S3 API) with Iceberg tables; the catalog is JDBC on Postgres (see
`docs/ADR/ADR-001-iceberg-catalog.md`). Trino is the query engine, Kestra the orchestrator, MLflow
the model registry, Superset the dashboard, and Postgres the state/metadata store plus the small
serving copy — never the warehouse.

Scope of this slice: one source (Algolia HN API), one lane, one model name (`hn_salary_model`),
one dashboard (`job-market-lakehouse`), local single-node deployment bound to loopback.

## 2. Actors

| Actor | Description | Interaction |
|---|---|---|
| Operator | Human running the local stack | `docker compose`, `deploy/run_stage.sh`, scripts |
| Scheduler / orchestrator | Kestra standalone server | Runs the six-task flow, per-task containers |
| Analyst | Reads gold marts | Superset SQL over Trino |
| Model consumer | Reads the serving worklist or registry | Postgres `serving.postings_worklist`, MLflow alias |

## 3. Assumptions

- Docker Desktop/Engine with Compose v2 and a mounted Docker socket for Kestra task containers.
- A single host; all published ports bind to `127.0.0.1` only.
- The Algolia HN API is public and reachable without a key.
- Credentials live in `.env` (git-ignored); `.env.example` documents the variable names.
- The task image `lakehouse-task:1.1.0` is built locally from `docker/Dockerfile.task`.
- Postgres is available for catalog bookkeeping, Kestra state, MLflow backend and Superset
  metadata.
- Data volume is small (hundreds of rows); no concurrency or multi-tenant concerns.

## 4. Out of scope

- Production deployment, TLS, SSO, secret management, multi-node/HA.
- Automated scheduling/triggers in Kestra (the flow has no `triggers:` block) — **Planned**.
- Automatic backfill of historical threads — **Planned**.
- Backup/restore and retention automation — **Planned**.
- Streaming ingestion, additional sources, data-quality alerting beyond the gate artifact.
- Model serving API; the consumer reads a table, not a REST endpoint.
- Any modification of other locally running stacks.

## 5. Use cases

**UC-01 Ingest.** Operator or scheduler runs `scripts/ingest.py --dt <date>`. The stage finds the
newest matching story via Algolia, stores the raw story JSON at
`s3://lake/bronze/hn_hiring/dt=<dt>/story_<id>.json`, flattens the comment tree, and merges rows
into `lake.bronze.hn_comments` on `_hash`. Re-running the same payload appends nothing.

**UC-02 Conform.** `scripts/conform.py` reads bronze, cleans HTML, parses company / role /
location / remote / salary by documented regexes, dedupes on `_hash`, and appends only new hashes to
`lake.silver.job_postings`. It reports parse coverage as a report file and a custom output marker.

**UC-03 Feature build.** `scripts/features.py` reads silver and rebuilds, wholesale,
`lake.gold.job_market_daily` (one row per posting day), `lake.gold.training_set` (labelled rows
only) and `lake.gold.train_reference` (every silver row, frozen for drift).

**UC-04 Train.** `scripts/train.py` reads `gold.training_set` and `silver.job_postings`, chooses
regression (>= 150 labelled rows) or a "discloses salary" classifier, fits an
encoder+estimator `Pipeline`, logs to MLflow experiment `hn_salary`, registers
`hn_salary_model`, and moves the `champion` alias only when the holdout metric strictly improves.

**UC-05 Score.** `scripts/score.py` resolves `models:/hn_salary_model@champion` through the
registry, loads the model from its `s3://` source, rebuilds `lake.gold.scores`, and rebuilds
`serving.postings_worklist` in Postgres from the top 200 predictions.

**UC-06 Monitor.** `scripts/monitor.py --dt <date> --gate-out gate.json` computes PSI between
`gold.train_reference` and current silver (plus an MAE delta in regression mode), writes
`gate.json` containing the breach decision, and always exits 0.

**UC-07 Dashboard.** `scripts/setup_superset.py` provisions a Trino database connection, datasets
for `gold.job_market_daily` and `gold.scores`, four charts and the `job-market-lakehouse`
dashboard. Analysts view the dashboard in Superset.

## 6. Functional requirements

| ID | Requirement | Input | Output | Rule | Acceptance |
|---|---|---|---|---|---|
| FR-001 | Ingest the newest hiring thread idempotently | Algolia `search_by_date` + `items/<id>` | Raw JSON in S3; rows in `bronze.hn_comments` | Title must match the who-is-hiring regex; MERGE on `_hash`, `WHEN NOT MATCHED` only | T-03; rerun inserts 0 new rows |
| FR-002 | Preserve the raw source payload verbatim | Algolia story JSON | `s3://lake/bronze/hn_hiring/dt=<dt>/story_<id>.json` | Body written without transformation | T-03 |
| FR-003 | Keep bronze immutable | Existing bronze rows | Unchanged rows | No UPDATE/DELETE path in ingest; append via MERGE | T-03 |
| FR-004 | Dedupe silver on the idempotency key | `bronze.hn_comments` | `silver.job_postings` | Skip repeated `_hash` in-run and against existing hashes | T-04 |
| FR-005 | Parse posting fields with documented regexes | Cleaned comment text | Typed silver columns + coverage report | Company/role/location/remote/salary rules in `conform.py`; NULL when unparsed | T-04; coverage reported |
| FR-006 | Rebuild the daily mart each run | Silver rows | `gold.job_market_daily` | DROP/CREATE/INSERT; one row per `posted_at` day; top-10 maps | T-05 |
| FR-007 | Build a labelled-only training set | Silver rows with `salary_mid` | `gold.training_set` | Keep rows where `salary_mid IS NOT NULL`; stamp `as_of` | T-06 |
| FR-008 | Freeze the drift reference population | All silver rows | `gold.train_reference` | One row per silver posting, `target` = 1.0 if labelled else 0.0 | T-07 |
| FR-009 | Select model mode on data, never fake it | Training/labelled counts | MLflow run + report | Regression if labelled >= 150, else classifier; grouped split by `company_bucket`, degrade below 5 groups | T-09 |
| FR-010 | Register the model and metrics in MLflow | Fitted `Pipeline` | Registry entry `hn_salary_model` | Log params/metrics/tags; `log_model` with the narrow skops trust list | T-09 |
| FR-011 | Promote the champion alias only on strict improvement | New holdout metric vs incumbent | Updated alias (or unchanged) | Move alias iff `metric > incumbent` (max) or `<` (min); a tie keeps the incumbent | T-09, T-10 |
| FR-012 | Score silver with the champion | `models:/hn_salary_model@champion` | `gold.scores` | Rebuild table; classifier scores all silver, regression only unlabelled rows | T-08 |
| FR-013 | Publish a serving worklist in Postgres | Silver ⋈ scores | `serving.postings_worklist` | TRUNCATE + INSERT top 200 by prediction desc; stamp `built_at`, `model_version`, `source_snapshot` | T-10 |
| FR-014 | Emit a drift/quality gate artifact | `gold.train_reference`, silver | `gate.json` | PSI per feature + metric delta; thresholds 0.2; write artifact and exit 0 | T-11 |
| FR-015 | Run all six stages through Kestra | Deployed flow revision | Kestra execution + task states | Sequential tasks in one flow, shared task image, report files as outputs | T-12 |
| FR-016 | Serve analytics through Trino | Trino `lake` catalog | Superset charts | Datasets built on `gold.job_market_daily` / `gold.scores`; dashboard provisioned by API | T-13, T-14 |
| FR-017 | Report each stage's outcome | Stage execution | `*_report.json` / `gate.json` | Write JSON report when `--report-out`/`--gate-out` is given | T-12 |
| FR-018 | Leave other stacks untouched | Host Docker state | Unchanged containers | Compose project `lakehouse`; loopback-only published ports | T-15 |

## 7. Business rules

- **BR-01 Idempotency key.** `_hash = sha1("<comment_id>|<created_at>|<text>")`. Bronze and
  silver both MERGE on `_hash` with `WHEN NOT MATCHED`; an identical rerun adds nothing.
- **BR-02 Alias promotion.** The `champion` alias moves only when the new holdout metric is
  *strictly* better in the mode's direction (`holdout_auc` max, `holdout_mae` min). Equal metrics
  keep the incumbent.
- **BR-03 Gate never fails the run.** `monitor.py` writes the breach decision into `gate.json` and
  exits 0 by design; orchestration must read the artifact, not the exit code, to act on a breach.
- **BR-04 Parse coverage is known and thin.** Measured on the 291-row manual run: salary range
  15.12% (44 rows), location 3.78% (11), remote true 37.46% (109); company and role parsed 0% on
  that run. Unparsed fields are NULL, never guessed.
- **BR-05 Salary units.** A midpoint is produced only when a whole range parses and both endpoints
  land in [5k, 500k] with a span >= 5k; `k` suffix implies x1000, a salary context word with an
  upper endpoint <= 350 implies x1000, otherwise absolute values in [1000, 400000] are kept.
  Hourly/date-like matches are rejected.
- **BR-06 Gold is derived.** Gold tables are dropped and rebuilt every features run. Old Iceberg
  data files may remain on SeaweedFS; this is accepted for the single-lane local repo.
- **BR-07 Serving cap.** `serving.postings_worklist` holds at most 200 rows (top predictions),
  rebuilt each score run.
- **BR-08 Reference population.** The drift reference is all silver rows the model could train on,
  not the labelled subset; comparing a filtered subset with the full population would report the
  filter as drift.
- **BR-09 Mode is recorded.** The active mode (`classifier`/`regression`) is written into MLflow
  tags, every report, and `gate.json`.

## 8. Traceability (FR -> TSD -> acceptance)

| FR | TSD section | Test |
|---|---|---|
| FR-001..FR-003 | TSD §5.1 Ingest, §3 Storage layout | T-03 |
| FR-004..FR-005 | TSD §5.2 Conform | T-04 |
| FR-006..FR-008 | TSD §5.3 Features | T-05, T-06, T-07 |
| FR-009..FR-011 | TSD §5.4 Train, §7 ML lifecycle | T-09, T-10 |
| FR-012..FR-013 | TSD §5.5 Score, §3.3 Postgres serving | T-08, T-10 |
| FR-014 | TSD §5.6 Monitor | T-11 |
| FR-015 | TSD §6 Orchestration | T-12 |
| FR-016 | TSD §2 Services, §5.7 Dashboard | T-13, T-14 |
| FR-017 | TSD §6 Orchestration (outputs) | T-12 |
| FR-018 | TSD §8 Security | T-15 |

## 9. Measured state (from verify/ACCEPTANCE.md)

All six services healthy; 292 bronze rows, 292 silver, 6 daily rows, 44 training rows (15.1%),
292 reference rows, 292 score rows, 200 serving rows; `hn_salary_model` version 4 with `champion`
resolving; Kestra execution `5cHBKIgOJmdj0bhBJymdJU` revision 4 SUCCESS with 6/6 tasks; gate
`breach=false`, `psi_max=0.0`; one dashboard with four charts returning rows over Trino.

Known limitation: the classifier holdout AUC is 0.506 (chance) on 73 rows — a data-volume problem
(292 postings, 44 labels), not a pipeline defect. See `docs/TEST_PLAN.md` caveats.

## 10. Planned (not built)

- Kestra schedule/trigger and retry policy — **Planned** (flow has no `triggers:`).
- Backfill of earlier monthly threads — **Planned**.
- Backup, restore and retention automation — **Planned**.
- Automated gate-driven promotion/blocking — **Planned** (gate is an artifact, not an enforcement).
- `--s3-copy` of `gate.json` in the deployed flow — **Planned** (script supports it; the flow does
  not pass the flag).
- Automated JDBC catalog bootstrap — **Planned** (`deploy/init_catalog.sql` is applied manually).
