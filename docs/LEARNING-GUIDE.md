# The lakehouse, explained by checking it

A hands-on guide to the `lakehouse-ml-platform` project. You do not need to read this in one
sitting. Follow the parts in order, run the commands, compare with "Expect", and only then move on.
Everything here was verified against the running stack on 2026-12-05.

Conventions:

- `[READ]` safe, changes nothing.
- `[WRITE]` changes data or state. Run only when you mean it.
- All commands start from the repo root:

```bash
cd /path/to/lakehouse-ml-platform
```

- Never paste `.env` contents into chat or commit it. When a command needs credentials, load them
  with `set -a; . ./.env; set +a` and reference the variable names.

---

## Part 0 — The mental model in 60 seconds

Three planes, one data path.

```
STORAGE                 COMPUTE                  ORCHESTRATION
SeaweedFS (S3)          Trino                    Kestra
  bucket: lake            catalog: lake            flow: job_market_pipeline_v2
  tables: Iceberg         schemas: bronze,         6 tasks, one container each
  files: parquet          silver, gold
        |                     |                        |
        +---------------------+------------------------+
                              |
                    METADATA / STATE / SERVING
                    Postgres (kestra, mlflow, superset,
                    iceberg_catalog, serving)
                    MLflow registry
                    Superset dashboards
```

Data path:

```
Algolia HN API
  -> ingest.py     -> bronze (raw JSON in S3 + 292 rows in Iceberg)
  -> conform.py    -> silver (parsed job postings)
  -> dbt build     -> gold.job_market_daily, gold.training_set
  -> features.py   -> gold.train_reference (frozen snapshot)
  -> train.py      -> MLflow run + registered model + champion alias
  -> score.py      -> gold.scores + serving.postings_worklist (Postgres)
  -> monitor.py    -> gate.json (PSI drift decision, never fails the run)
  -> Superset      -> charts over gold through Trino
```

The one-sentence version of each service:

| Service | What it is | Why it exists |
|---|---|---|
| SeaweedFS | S3-compatible object store | Holds Iceberg data files, Iceberg metadata, raw bronze JSON, MLflow artifacts |
| Trino | Distributed SQL query engine | Reads Iceberg tables; it stores nothing itself |
| Postgres | Ordinary relational DB | Kestra state, MLflow backend, Superset metadata, Iceberg catalog pointers, small serving copy |
| Iceberg | Table format | Turns a folder of parquet files into a table with snapshots and schema |
| Kestra | Orchestrator | Runs the six tasks in order, one container per task |
| dbt | SQL transformation framework | Builds gold marts and runs data tests |
| MLflow | Experiment tracking + model registry | Stores runs, metrics, model versions, the `champion` alias |
| Superset | BI tool | Charts and one dashboard, querying Trino |

Key idea: **Trino is not a database.** It is a query layer. The bytes live in SeaweedFS; the table
definition and snapshot pointers live in the Iceberg catalog (Postgres, schema `iceberg_catalog`).

---

## Part 1 — The map: where everything lives

### 1.1 Repo layout

```bash
find . -maxdepth 2 -type f | sort | sed 's|^\./||' | head -60
```

| Path | What it is |
|---|---|
| docker-compose.yml | Six services, ports, volumes, healthchecks |
| .env | Secrets and settings (git-ignored; never print) |
| .env.example | Variable names with placeholder values |
| scripts/common.py | Shared helpers: env config, Trino, S3, MERGE, text cleaning |
| scripts/ingest.py | Stage 1: HN -> bronze |
| scripts/conform.py | Stage 2: bronze -> silver (regex parsing) |
| scripts/features.py | Stage 3: silver -> gold (default), or reference-only |
| scripts/train.py | Stage 4: gold.training_set -> MLflow |
| scripts/score.py | Stage 5: champion -> gold.scores + serving PG |
| scripts/monitor.py | Stage 6: PSI drift gate -> gate.json |
| scripts/parse_eval.py | Read-only parse coverage report |
| scripts/setup_superset.py | Provisions Superset via REST API |
| scripts/deploy_flows.py | Uploads scripts and flow YAML to Kestra, optionally runs it |
| dbt/ | dbt project: staging + marts + tests |
| flows/job_market_pipeline.yaml | v1 flow (features.py owns gold) |
| flows/job_market_pipeline_v2.yaml | v2 flow (dbt owns gold) |
| deploy/run_stage.sh | Runs one stage locally in the task image |
| docker/Dockerfile.task | The task image (python + mlflow + dbt) |
| docs/ | FSD, TSD, ADRs, data dictionary, runbook, test plan |
| verify/ACCEPTANCE.md | The 15 measured acceptance checks |
| artifacts/ | Local outputs from runs (git-ignored) |

### 1.2 Containers and ports

```bash
docker compose ps
```

Expect six services, all `healthy`:

| Container | Host port | Talk to it with |
|---|---|---|
| lakehouse-postgres | 5442 | `docker exec lakehouse-postgres psql -U postgres ...` |
| lakehouse-seaweedfs | 9333/9340/8888/8333/8181 | S3 API on 8333 |
| lakehouse-trino | 8090 | `docker exec lakehouse-trino trino --execute "..."` |
| lakehouse-mlflow | 5002 | http://localhost:5002 |
| lakehouse-kestra | 8082 | http://localhost:8082 |
| lakehouse-superset | 8089 | http://localhost:8089 |

All binds are `127.0.0.1`: nothing is exposed to the network.

### 1.3 Volumes (where the data actually is)

```bash
docker volume ls | grep lakehouse
```

- `lakehouse_lakehouse-pgdata` — Postgres data
- `lakehouse_seaweedfs-data` — all Iceberg files, raw JSON, MLflow artifacts
- `lakehouse_kestra-storage` — Kestra internal storage
- `lakehouse_superset-home` — Superset home

Deleting a volume deletes its data. `docker compose down` keeps volumes; `down -v` destroys them.

---

## Part 2 — Health check routine (run this every time you sit down)

```bash
cd /path/to/lakehouse-ml-platform
docker compose ps
docker exec lakehouse-trino trino --execute "SELECT 1"
curl -s http://localhost:5002/health
curl -s http://localhost:8089/health
```

Expect:

- six services `Up (healthy)`
- `"1"` from Trino
- MLflow `OK`
- Superset `OK`

If a service is not healthy:

```bash
docker compose logs --tail=50 lakehouse-trino
docker inspect --format '{{json .State.Health}}' lakehouse-trino | head -c 800
```

Read the health log, not just the status. "starting" means wait; "unhealthy" means read logs.

---

## Part 3 — Storage tour: S3, Iceberg, Trino

### 3.1 See the bucket and the raw payload [READ]

The task image has boto3. `--env-file .env` passes credentials without printing them.

```bash
docker run --rm --network lakehouse-net --env-file .env \
  -e S3_ENDPOINT=http://seaweedfs:8333 lakehouse-task:1.1.0 \
  python -c "import boto3,os; s3=boto3.client('s3',endpoint_url=os.environ['S3_ENDPOINT'],aws_access_key_id=os.environ['S3_ACCESS_KEY'],aws_secret_access_key=os.environ['S3_SECRET_KEY'],region_name='us-east-1'); print([b['Name'] for b in s3.list_buckets()['Buckets']])"
```

Expect `['lake']`.

List the raw bronze payloads:

```bash
docker run --rm --network lakehouse-net --env-file .env \
  -e S3_ENDPOINT=http://seaweedfs:8333 lakehouse-task:1.1.0 \
  python -c "import boto3,os; s3=boto3.client('s3',endpoint_url=os.environ['S3_ENDPOINT'],aws_access_key_id=os.environ['S3_ACCESS_KEY'],aws_secret_access_key=os.environ['S3_SECRET_KEY'],region_name='us-east-1'); [print(o['Key'], o['Size']) for o in s3.list_objects_v2(Bucket='lake',Prefix='bronze/hn_hiring/').get('Contents',[])]"
```

Expect one object like:

```
bronze/hn_hiring/dt=2026-11-07/story_50338728.json   <bytes>
```

This is the whole HN story, comments included, exactly as Algolia returned it. Bronze is the
"evidence" layer: nothing is edited here.

Now list Iceberg data files under the same bucket:

```bash
docker run --rm --network lakehouse-net --env-file .env \
  -e S3_ENDPOINT=http://seaweedfs:8333 lakehouse-task:1.1.0 \
  python -c "import boto3,os; s3=boto3.client('s3',endpoint_url=os.environ['S3_ENDPOINT'],aws_access_key_id=os.environ['S3_ACCESS_KEY'],aws_secret_access_key=os.environ['S3_SECRET_KEY'],region_name='us-east-1'); ks=[o['Key'] for o in s3.list_objects_v2(Bucket='lake',Prefix='bronze/hn_comments').get('Contents',[])]; print(len(ks)); [print(k) for k in ks[:5]]"
```

Expect many keys under `bronze/hn_comments-<uuid>/data/*.parquet` and `metadata/*.json`. That is
Iceberg: metadata JSON points at parquet files; the catalog points at the metadata.

### 3.2 See the Iceberg catalog in Postgres [READ]

The table definitions are rows, not files:

```bash
docker exec lakehouse-postgres psql -U postgres -d lakehouse -c \
  "select table_namespace, table_name, metadata_location from iceberg_catalog.iceberg_tables order by 1,2"
```

Expect rows for `bronze.hn_comments`, `silver.job_postings`, `gold.*` and `gold_dev.*`.
`metadata_location` is an `s3://lake/.../metadata/....json` path.

Namespaces:

```bash
docker exec lakehouse-postgres psql -U postgres -d lakehouse -c \
  "select * from iceberg_catalog.iceberg_namespace_properties order by 1"
```

Why this matters: if you delete a table's metadata file, the table breaks even though the parquet
files still exist. The catalog is the source of truth for "what is a table".

### 3.3 Query through Trino [READ]

```bash
docker exec lakehouse-trino trino --execute "SHOW CATALOGS"
docker exec lakehouse-trino trino --execute "SHOW SCHEMAS FROM lake"
docker exec lakehouse-trino trino --execute "SHOW TABLES FROM lake.silver"
```

Expect catalogs `lake`, `system`; schemas `bronze, gold, gold_dev, information_schema, silver`;
tables as built.

Describe a table:

```bash
docker exec lakehouse-trino trino --execute "DESCRIBE lake.silver.job_postings"
```

Trino's `DESCRIBE` returns four columns: name, type, extra, comment. Compare the types with the
`SILVER_COLS` list in `scripts/conform.py` (lines 156-176).

---

## Part 4 — The data walk: one table at a time

For each table: what it is, its grain (one row = ?), the check query, and what to notice.

### 4.1 bronze.hn_comments — raw material [READ]

Grain: one row per HN comment in the newest "Who is hiring?" thread.

```bash
docker exec lakehouse-trino trino --execute "SELECT count(*) FROM lake.bronze.hn_comments"
docker exec lakehouse-trino trino --execute "SELECT id, author, created_at, is_reply, substr(text,1,120) FROM lake.bronze.hn_comments ORDER BY created_at LIMIT 5"
```

Expect 292 rows. `text` is HTML-ish and unmodified. `is_reply` marks replies to a top-level posting.

Check the idempotency key:

```bash
docker exec lakehouse-trino trino --execute "SELECT count(*), count(distinct _hash) FROM lake.bronze.hn_comments"
```

Both numbers equal 292. `_hash = sha1(id|created_at|text)` from `ingest.py` line 106. This is why
rerunning ingest does not duplicate rows.

### 4.2 silver.job_postings — parsed postings [READ]

Grain: one row per unique comment, parsed into fields.

```bash
docker exec lakehouse-trino trino --execute "SELECT count(*) FROM lake.silver.job_postings"
docker exec lakehouse-trino trino --execute "SELECT posting_id, company, role_title, location, remote, salary_min, salary_max, salary_mid, currency FROM lake.silver.job_postings WHERE salary_mid IS NOT NULL LIMIT 5"
```

Expect 292 rows; only 44 have `salary_mid` (15.1%).

Coverage check, the honest scorecard:

```bash
docker exec lakehouse-trino trino --execute "SELECT count(*) AS rows, count(salary_mid) AS salary, round(100.0*count(salary_mid)/count(*),2) AS salary_pct, count(location) AS location, round(100.0*count(location)/count(*),2) AS location_pct, count_if(remote) AS remote FROM lake.silver.job_postings"
```

Expect salary ~15%, location ~3.8%, remote a few dozen. Company and role fields parse to NULL on
this corpus; `parse_eval.py` reports that explicitly.

A posting that failed to parse is still a row — NULLs are data too:

```bash
docker exec lakehouse-trino trino --execute "SELECT posting_id, company, role_title, location, salary_text FROM lake.silver.job_postings WHERE salary_mid IS NULL LIMIT 5"
```

### 4.3 gold.job_market_daily — the business mart [READ]

Grain: one row per posting day.

```bash
docker exec lakehouse-trino trino --execute "SELECT posting_day, postings, postings_with_salary, remote_share FROM lake.gold.job_market_daily ORDER BY posting_day"
```

Expect 6 rows. `top_locations` and `role_mix` are Trino `map(varchar,bigint)` columns; inspect one:

```bash
docker exec lakehouse-trino trino --execute "SELECT posting_day, top_locations, role_mix FROM lake.gold.job_market_daily ORDER BY posting_day DESC LIMIT 2"
```

This is what Superset reads through Trino.

### 4.4 gold.training_set — what the model trains on [READ]

Grain: one labelled (salary parsed) posting.

```bash
docker exec lakehouse-trino trino --execute "SELECT count(*) FROM lake.gold.training_set"
docker exec lakehouse-trino trino --execute "SELECT as_of, run_id, posting_id, company_bucket, role_bucket, location_bucket, remote, salary_mid FROM lake.gold.training_set LIMIT 5"
```

Expect 44 rows. `run_id` is the Kestra execution id that built it (or `manual`).

### 4.5 gold.train_reference — the frozen comparison population [READ]

Grain: one per silver row at snapshot time.

```bash
docker exec lakehouse-trino trino --execute "SELECT count(*) FROM lake.gold.train_reference"
docker exec lakehouse-trino trino --execute "SELECT as_of, count(*) FROM lake.gold.train_reference GROUP BY 1"
```

Expect 292 rows. It is deliberately NOT a dbt model: it must stay frozen at train time, otherwise
drift compares today's data with today's data and always reports PSI 0.

### 4.6 gold.scores — model output [READ]

Grain: one per scored posting.

```bash
docker exec lakehouse-trino trino --execute "SELECT count(*), min(prediction), max(prediction), avg(prediction) FROM lake.gold.scores"
docker exec lakehouse-trino trino --execute "SELECT posting_id, prediction, mode, model_version, scored_at FROM lake.gold.scores LIMIT 5"
```

Expect 292 rows. In classifier mode `prediction` is P(discloses salary), not a salary.

### 4.7 serving.postings_worklist — the serving copy [READ]

Grain: one row per worklist item (top 200 by prediction).

```bash
docker exec lakehouse-postgres psql -U postgres -d lakehouse -c "select count(*) from serving.postings_worklist"
docker exec lakehouse-postgres psql -U postgres -d lakehouse -c "select posting_id, company, prediction, model_version, source_snapshot, built_at from serving.postings_worklist order by prediction desc limit 5"
```

Expect 200 rows. Note `source_snapshot` and `model_version`: every serving row can be traced to a
model version and a data snapshot.

### 4.8 MLflow registry [READ]

```bash
curl -s "http://localhost:5002/api/2.0/mlflow/registered-models/get?name=hn_salary_model" | head -c 600
```

Expect a `registered_model` with `latest_versions`. The `champion` alias is what score.py resolves:

```bash
curl -s "http://localhost:5002/api/2.0/mlflow/registered-models/alias?name=hn_salary_model&alias=champion" | head -c 400
```

Or open http://localhost:5002 in a browser.

---

## Part 5 — The scripts, one by one

Read the code in this order: `common.py`, `ingest.py`, `conform.py`, `features.py`, `train.py`,
`score.py`, `monitor.py`. Each section below gives the role, the key code, how to run it, and what
to check.

### 5.1 common.py — the shared toolbox

- Config from env with defaults (lines 14-36). Note the defaults point at
  `host.docker.internal`, because scripts run inside containers.
- `s3_client()` (line 42): boto3, path-style, SigV4.
- `trino_connect()`, `trino_query()`, `trino_execute()` (55-103): thin wrappers.
- `merge_rows()` (140): builds one `MERGE INTO ... WHEN NOT MATCHED` per chunk, casting every value
  to the target column type from `information_schema`. This is the idempotency engine.
- `clean_text()` (220): HTML unescape + tag strip + whitespace collapse.
- `norm_company()` and `role_bucket()` (229-265): normalization and a 13-bucket role classifier.

Read `merge_rows` twice. It explains why reruns are safe and why type mismatches were a real bug.

### 5.2 ingest.py — API to bronze

- `find_newest_story()` (48): Algolia search, title regex.
- `flatten()` (63): depth-first walk of the comment tree; `is_reply` marks non-top-level.
- S3 put (92): raw JSON at `bronze/hn_hiring/dt=<dt>/story_<id>.json`.
- `_hash` (106): sha1 of `id|created_at|text`.
- `merge_rows` (122) in chunks of 250.

Run it [WRITE, but idempotent]:

```bash
bash deploy/run_stage.sh ingest --dt 2026-12-05 --report-out /app/artifacts/ingest_report.json
```

Check: report says `merged_rows`; run it twice and the second run should insert 0 new rows
(MERGE on `_hash`). Bronze count stays 292.

### 5.3 conform.py — regex parsing

- Regexes at lines 44-62, documented in the module docstring.
- `parse_salary()` (119): range, range-k, single-k, then a unit heuristic; guards 5k..500k and a
  span of at least 5k. Only ranges produce a midpoint.
- `main()` (179): reads bronze, dedupes on `_hash` inside the run, parses, computes coverage,
  reads existing silver hashes (225), inserts only new ones.
- Coverage report structure at 232-249.

Run [WRITE]:

```bash
bash deploy/run_stage.sh conform --report-out /app/artifacts/conform_report.json
```

Check: `rows_newly_inserted` is 0 on a rerun; `parse_coverage.salary_range_parsed.pct` ~15.07.

### 5.4 features.py — gold, or just the reference

Default behavior rebuilds `job_market_daily`, `training_set` and `train_reference` (lines 130-176).
Since Phase 2, dbt owns the first two; the flow calls `--reference-only` (line 92) so this script
only refreshes `train_reference`.

Run [WRITE]:

```bash
bash deploy/run_stage.sh features --report-out /app/artifacts/features_report.json
bash deploy/run_stage.sh features --reference-only
```

Check: default rebuilds daily (6 rows) and training (44); reference-only leaves those alone and
refreshes the 292-row reference.

Why the reference must be frozen: `monitor.py` compares the current silver distribution against
the population the model actually saw. Comparing against the filtered training rows would report
a fake PSI driven by the filter.

### 5.5 train.py — the model and the registry

- Mode selection (103): `>=150` labelled rows -> regression; otherwise classifier. Today: 44 ->
  classifier.
- `grouped_split()` (36): GroupShuffleSplit by company; degrades to random with a warning when
  fewer than 5 company groups exist.
- Pipeline (132): OrdinalEncoder + HistGradientBoosting in ONE object. This fixed real
  training-serving skew; the encoder used to be thrown away.
- MLflow run (152-174): params, metrics, tags, model, `registered_model_name`.
- Champion rule (176-190): the alias moves only on a strictly better holdout metric; a tie keeps
  the incumbent.

Run [WRITE]:

```bash
bash deploy/run_stage.sh train --report-out /app/artifacts/train_report.json
```

Check: report `mode=classifier`, `metric_name=holdout_auc`, `champion_changed` true/false, and the
new version in MLflow.

### 5.6 score.py — alias to predictions to serving

- `load_champion()` (52): resolves the alias through the registry, then loads the model bytes from
  its `s3://` source (70). The artifact proxy answers ranged GETs with 200 + full body, which makes
  MLflow's chunked client retry forever; the S3 path avoids that.
- Rebuild `gold.scores` (113): drop/create/insert.
- Worklist (142): join silver x scores, top 200 by prediction desc, truncate + insert into
  Postgres (166) with `model_version`, `source_snapshot`, `built_at`.

Run [WRITE]:

```bash
bash deploy/run_stage.sh score --report-out /app/artifacts/score_report.json
```

Check: `scored_rows` 292, `serving_rows` 200, model version matches the alias.

### 5.7 monitor.py — the drift gate

- `psi_categorical()` (41) and `psi_numeric()` (50): PSI by hand, no external package.
- Reference read (89): `gold.train_reference`; fallback to training_set if missing.
- PSI computed per feature (105-109); `psi_max` and `drifted` (133-134).
- Metric delta only in regression mode and only on newly labelled rows.
- Writes gate.json (167) and prints a Kestra output marker (174); **always exits 0**. The decision
  lives in the artifact, not the exit code.

Run [WRITE the artifact]:

```bash
bash deploy/run_stage.sh monitor --dt 2026-12-05 --gate-out /app/artifacts/gate.json
```

Check `artifacts/gate.json`: `psi_max`, `psi_by_feature`, `breach`, `reference.rows` 292,
`current.rows` 292.

### 5.8 parse_eval.py — read-only quality report [READ]

```bash
bash deploy/run_stage.sh parse_eval
```

Expect salary 15.07%, location 3.77%, per-pattern hit counts, and `reparse_matches_silver=true`.

### 5.9 setup_superset.py — dashboards as code

Idempotent provisioning: login -> CSRF -> database (`lakehouse_trino`) -> datasets
(`gold.job_market_daily`, `gold.scores`) -> four charts -> dashboard `job-market-lakehouse`.
`--check` prints counts without changing anything.

### 5.10 deploy_flows.py — push to Kestra

Uploads `scripts/*.py` as namespace files, renders `__PLACEHOLDER__` tokens from the deployer's
env, PUTs the flow YAML, and with `--run` triggers an execution and polls to a terminal state.
This is why credentials never live in the flow file in git.

---

## Part 6 — Orchestration: reading Kestra

### 6.1 The flow file

Open `flows/job_market_pipeline_v2.yaml`. Structure:

- `id`, `namespace`, `inputs` (dt)
- `tasks:` six entries. Each is a `Commands` task with `containerImage: lakehouse-task:1.1.0`,
  `namespaceFiles` (scripts/** and dbt/**), an `env:` block, `outputFiles`, and `commands`.
- v2 order: conform -> dbt_build -> features_reference -> train -> score -> monitor.
- `outputs:` expose report files; `errors:` logs a failure message.

The trick to understand: the task container is a **sibling** of Kestra, not a child of the stack.
It reaches services through `host.docker.internal:<published host port>`. That is why the env block
uses 8333, 8090, 5002, 5442.

### 6.2 Look at what is deployed [READ]

```bash
set -a; . ./.env; set +a
curl -s -u "$KESTRA_ADMIN_USER:$KESTRA_ADMIN_PASSWORD" \
  "http://localhost:8082/api/v1/main/flows/project01.job_market/job_market_pipeline_v2" | head -c 400
```

Expect a flow JSON with `revision` and `tasks`. v1 should still exist at its old revision.

### 6.3 Run it and read the execution [WRITE]

Through the UI (http://localhost:8082, credentials in `.env`), or:

```bash
set -a; . ./.env; set +a
curl -s -u "$KESTRA_ADMIN_USER:$KESTRA_ADMIN_PASSWORD" -X POST \
  "http://localhost:8082/api/v1/main/executions/project01.job_market/job_market_pipeline_v2?dt=2026-12-05"
```

Then fetch the execution id it returns:

```bash
curl -s -u "$KESTRA_ADMIN_USER:$KESTRA_ADMIN_PASSWORD" \
  "http://localhost:8082/api/v1/main/executions/<id>" | head -c 600
```

Read the per-task states. The `run_id` written into `gold.training_set` is that execution id — a
direct link between orchestration and data.

Note: `deploy_flows.py` currently targets v1 only. Uploading v2 was done once with the Kestra API;
if you change v2, either extend that script or PUT the YAML directly.

---

## Part 7 — The dbt layer

### 7.1 Why dbt exists here

Before Phase 2, `features.py` built gold with Python loops and literal INSERTs. dbt replaces the
SQL-shaped part with models and tests: declarative SQL, a dependency DAG, and tests that fail the
build on bad data.

### 7.2 Project structure

```bash
find dbt -maxdepth 3 -type f | sort
```

- `dbt_project.yml` — project name, paths.
- `profiles.yml` — Trino connection; `dev` target writes `gold_dev`, `prod` writes `gold`.
- `models/sources.yml` — declares bronze and silver as sources with tests.
- `models/staging/stg_job_postings.sql` — typed projection view.
- `models/marts/job_market_daily.sql` — daily aggregates, top-10 maps via row_number + map_agg.
- `models/marts/training_set.sql` — labelled rows; `as_of` and `run_id` stamped.
- `tests/*.sql` — singular tests (row counts, coverage floors, salary non-negative).

Deliberate omission: `train_reference` is not a model. It is a snapshot, not a derived table.

### 7.3 Run it [WRITE]

Dev first (safe, writes `gold_dev`):

```bash
DBT_TARGET=dev bash deploy/run_stage.sh dbt
```

Prod (writes the live gold):

```bash
bash deploy/run_stage.sh dbt
```

The wrapper runs:

```
dbt build --project-dir /app/dbt --profiles-dir /app/dbt --target <dev|prod>
```

`dbt build` = run models + run tests in DAG order. A failing test stops the build.

### 7.4 Read the result

```bash
docker exec lakehouse-trino trino --execute "SELECT count(*) FROM lake.gold_dev.job_market_daily"
docker exec lakehouse-trino trino --execute "SELECT count(*) FROM lake.gold_dev.training_set"
docker exec lakehouse-trino trino --execute "SELECT count(*) FROM lake.gold.job_market_daily"
```

Expect 6 / 44 / 6.

Parity check, both directions:

```bash
docker exec lakehouse-trino trino --execute "SELECT count(*) FROM (SELECT posting_day, postings, postings_with_salary, remote_share, as_of FROM lake.gold_dev.job_market_daily EXCEPT SELECT posting_day, postings, postings_with_salary, remote_share, as_of FROM lake.gold.job_market_daily)"
```

0 means identical. Run the reverse EXCEPT too; both must be 0.

### 7.5 Add a test (your first dbt exercise) [WRITE, dev only]

Create `dbt/tests/assert_remote_share_between_0_and_1.sql`:

```sql
select posting_day, remote_share
from {{ ref('job_market_daily') }}
where remote_share < 0 or remote_share > 1
```

Run `DBT_TARGET=dev bash deploy/run_stage.sh dbt --select job_market_daily assert_remote_share_between_0_and_1`.
Expect PASS. Then deliberately break it (`> 0.99`) and watch the build fail. Revert.

---

## Part 8 — End-to-end acceptance checklist

Run these in order. Numbers are from 2026-12-05.

| # | Check | Command | Expect |
|---|---|---|---|
| 1 | Services | `docker compose ps` | 6 healthy |
| 2 | Schemas | `SHOW SCHEMAS FROM lake` | bronze, silver, gold, gold_dev |
| 3 | Bronze rows | `SELECT count(*) FROM lake.bronze.hn_comments` | 292 |
| 4 | Silver rows | `SELECT count(*) FROM lake.silver.job_postings` | 292 |
| 5 | Daily rows | `SELECT count(*) FROM lake.gold.job_market_daily` | 6 |
| 6 | Training rows | `SELECT count(*) FROM lake.gold.training_set` | 44 |
| 7 | Reference rows | `SELECT count(*) FROM lake.gold.train_reference` | 292 |
| 8 | Scores | `SELECT count(*) FROM lake.gold.scores` | 292 |
| 9 | Serving | `psql ... "select count(*) from serving.postings_worklist"` | 200 |
| 10 | Model alias | MLflow API alias=champion | resolves |
| 11 | Gate | `cat artifacts/gate.json` | breach false, reference 292 |
| 12 | dbt dev parity | EXCEPT both ways | 0 / 0 |
| 13 | Flow v2 | Kestra execution | 6 tasks SUCCESS |
| 14 | Superset | `--check` | 1 dashboard, 4 charts |
| 15 | .env | `git ls-files \| grep -c '^\.env$'` | 0 |

Two behavioral checks worth doing once:

- Idempotency: run `ingest` and `conform` again; both report 0 new rows; counts unchanged.
- Traceability: pick a `posting_id` from serving, find the same id in silver, bronze (`id`), and
  gold.scores. You have followed one row through every layer.

---

## Part 9 — Troubleshooting playbook

| Symptom | Cause | Fix |
|---|---|---|
| `docker` cannot connect | Docker Desktop not running / not signed in | Start Docker Desktop, sign in |
| Service `unhealthy` | Startup dependency or port collision | `docker compose logs --tail=50 <svc>` |
| Trino `TABLE_NOT_FOUND` | Catalog or schema wrong | `SHOW SCHEMAS`, check `CATALOG_MODE` |
| Trino boot fails on catalog props | Unknown property for this Trino version | Compare `trino/catalog/jdbc/lake.properties` with docs |
| MLflow load hangs | Artifact proxy ranged GET bug | score.py loads from `s3://`, keep it that way |
| `pg_restore: end of file` | Binary dump written through `docker exec -t` | Re-run without `-t` |
| Kestra task cannot see env | Server env allowlist filters `{{ envs.X }}` | Deploy renders placeholders from `.env` |
| dbt cannot connect | `TRINO_HOST` default | Inside container use `host.docker.internal` |
| dbt test fails the build | Real data issue | Read the test SQL; do not lower the threshold blindly |
| Port 8080 conflict | Kestra owns it | Trino 8090, SeaweedFS volume 9340 |

Log locations:

- Docker: `docker compose logs <service>`
- Kestra: UI execution page; container logs
- dbt: `dbt/logs/dbt.log`, `dbt/target/run_results.json`
- Stage reports: `artifacts/*_report.json`
- Postgres: `docker exec lakehouse-postgres psql ...`

---

## Part 10 — Glossary

- **Medallion**: bronze raw, silver cleaned, gold business-ready.
- **Iceberg**: table format; metadata JSON + parquet snapshots; supports schema evolution.
- **Catalog**: the pointer store (here Postgres `iceberg_catalog`) that says which metadata file is
  the current table.
- **Trino**: SQL engine that reads the table format; no storage of its own.
- **Idempotency**: rerunning a stage does not duplicate rows; enforced by `_hash` + MERGE.
- **PSI**: population stability index; <0.1 stable, 0.1-0.2 moderate, >0.2 major shift.
- **Champion alias**: a registry pointer to the production model version; moves only on a strictly
  better metric.
- **Training-serving skew**: training and scoring see different feature transforms; fixed by
  shipping the encoder inside the model pipeline.
- **Drift gate**: a decision artifact, not an exception; the pipeline always exits 0.
- **dbt model**: a SQL select that dbt materializes as a view or table.
- **dbt test**: a SQL query that returns failing rows; zero rows = pass.
- **Snapshot**: an Iceberg version of a table at a point in time.

---

## Part 11 — A three-day learning path

Day 1 — storage and data
1. Part 2 health checks.
2. Part 3.1-3.3: see the bucket, catalog, Trino.
3. Part 4.1-4.7: run every count query; write down the grain of each table in your own words.
4. Exercise: trace one posting id from bronze to serving.

Day 2 — code and orchestration
1. Read `common.py` and `ingest.py`; explain `_hash` and `merge_rows` out loud.
2. Read `conform.py`; pick three postings and predict what the regexes will parse.
3. Read `features.py`, `train.py`, `score.py`, `monitor.py` in that order.
4. Run the pipeline stage by stage with `deploy/run_stage.sh`, reading each report.
5. Open Kestra, run v2, follow the execution graph.

Day 3 — dbt and change
1. Read `dbt/models/marts/*.sql`; compare with the old Python logic.
2. Run dev build; do the parity EXCEPT check.
3. Add the remote_share test; break it; fix it.
4. Read `gate.json` and explain why `breach` is false.
5. Write a one-page summary of the system in your own words. If you can explain the data path and
   why each layer exists, you understand it.

---

## Appendix — File and line reference

| File | Lines | Look at |
|---|---|---|
| scripts/common.py | 269 | 140 merge_rows, 220 clean_text, 240 role buckets |
| scripts/ingest.py | 148 | 48 find story, 63 flatten, 92 S3 put, 106 hash |
| scripts/conform.py | 258 | 44-62 regexes, 119 parse_salary, 179 main |
| scripts/features.py | 176 | 92 reference-only, 130-176 rebuild |
| scripts/train.py | 234 | 36 split, 103 mode, 132 pipeline, 176 champion |
| scripts/score.py | 203 | 52 load_champion, 70 s3 model uri, 142 worklist |
| scripts/monitor.py | 179 | 41/50 PSI, 89 reference, 133 breach |
| dbt/models/marts/job_market_daily.sql | 97 | CTE ranking + map_agg |
| dbt/models/marts/training_set.sql | 27 | run_id + as_of stamping |
| flows/job_market_pipeline_v2.yaml | ~200 | task env and ordering |
| docker-compose.yml | 240 | services, ports, healthchecks |
