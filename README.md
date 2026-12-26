# lakehouse-ml-platform

A single-node medallion lakehouse with four working data lanes and an end-to-end ML lifecycle.

SeaweedFS stores the data, Iceberg is the table format, Trino is the SQL engine, dbt builds the
marts, Kestra orchestrates, MLflow versions the model, Superset serves the dashboards, and Postgres
holds state, metadata and a serving copy — not the warehouse.

![Architecture overview: sources to Kestra, bronze/silver/gold on Iceberg, Trino, MLflow, Superset and a PSI monitor](docs/architecture.svg)

[Open the detailed architecture diagram](docs/architecture-detailed.svg).

**2-minute walkthrough:** [docs/demo.mp4](docs/demo.mp4) — architecture, Superset, Kestra and the
MLflow registry in one pass, with captions.

## What is actually running

Verified against the local stack on 2026-12-26:

| Piece | State |
|---|---|
| Services | 6 containers: Postgres, SeaweedFS, Trino, MLflow, Kestra, Superset |
| Storage | `s3://lake` on SeaweedFS; Iceberg catalog bookkeeping in Postgres (`CATALOG_MODE=jdbc`) |
| Job-market lane | 292 HN "Who is hiring?" comments parsed; 44 salary ranges (15.1%) |
| Gold table | `gold.job_market_daily` — 6 posting days, 2026-11-02 to 2026-11-07 |
| Orchestration | `job_market_pipeline_v2`: two SUCCESS runs (30.9 s and 35.0 s) |
| Model registry | `hn_salary_model`: 8 versions; alias `@champion` → version 6; latest version 8 |
| Serving table | `serving.postings_worklist` — 200 rows |
| Dashboards | 4 Superset dashboards, charts linked and reading Trino catalog `lake` |

## Screenshots

### Superset — Job market dashboard

![Job market dashboard with postings per day, salary disclosure share, daily detail and mean champion score](docs/images/superset-job-market.png)

### MLflow — model registry

![MLflow hn_salary_model version history with the champion alias on version 6](docs/images/mlflow-model-registry.png)

### Kestra — successful pipeline runs

![Kestra job_market_pipeline_v2 executions showing two successful runs](docs/images/kestra-executions.png)

## How the job-market lane works

```
Hacker News (Algolia API)
        │
        ▼  ingest
bronze.hn_comments (raw JSON in S3, indexed in Trino)
        │
        ▼  conform
silver.job_postings (typed rows; regex parse of company, role, location, remote, salary)
        │
        ▼  dbt + features
gold.job_market_daily · gold.training_set · gold.train_reference · star-schema marts
        │
        ├──▶ train ──▶ MLflow run + hn_salary_model version; alias moves only on strict improvement
        ├──▶ score ──▶ gold.scores + serving.postings_worklist
        └──▶ monitor ─▶ gate.json (PSI against the frozen training population)
```

The stages are `ingest → conform → dbt build → features --reference-only → train → score → monitor`.
Each stage is a separate argparse CLI; `flows/job_market_pipeline_v2.yaml` wires them together.
`deploy/run_stage.sh` runs a stage in the same `lakehouse-task` image that Kestra uses, so a green
local run and a green Kestra run mean the same thing.

### The ML lane, honestly

`gold.training_set` has 44 salary-disclosed postings out of 292 (15.1%) as positive labels, and
trains on 292 rows with a 73-row holdout — so the model is a smoke test of the lifecycle, not a
production predictor: AUC swings between 0.50 and 0.83 across versions (v8 latest 0.56, champion
v6 0.83). The registry still exercises the full contract: versioning, a `@champion` alias,
scoring through the alias, and a PSI gate compared against the frozen `gold.train_reference`
population.

## The four lanes

| Lane | Source | Gold outputs | Superset dashboard |
|---|---|---|---|
| Job market | Hacker News "Who is hiring?" via Algolia | `job_market_daily`, `training_set`, star marts | Job market — lakehouse lane |
| Apple prices | iBox desktop prices | `apple_price_daily`, `apple_price_features`, `apple_price_latest` | Apple price tracker |
| Food × weather | PIHPS staple foods + Open-Meteo rainfall | `food_prices_daily`, `weather_region_daily`, `food_weather_leadlag`, `food_weather_summary` | Food × weather |
| Tech signals | PyPI / npm downloads + HN mentions | tech share, download-growth and signal marts | Tech signals |

The apple lane is currently paused in Kestra (flow disabled at revision 5); its tables and
dashboard remain queryable. Details per lane are in [docs/APPLE-PRICES.md](docs/APPLE-PRICES.md),
[docs/FOOD-WEATHER.md](docs/FOOD-WEATHER.md) and the repo docs.

## Quickstart

Prerequisites: Docker Desktop, Python 3.11+ (only for the setup scripts), and about 6 GB of free
RAM. Everything binds to `127.0.0.1`.

```bash
git clone https://github.com/gilangsamudra/lakehouse-ml-platform.git
cd lakehouse-ml-platform
cp .env.example .env
docker build -f docker/Dockerfile.task -t lakehouse-task:1.1.0 .
docker compose up -d
docker compose ps                         # wait for six healthy services
python scripts/setup_superset.py          # database, datasets, charts, dashboard (idempotent)
```

Then open:

- Superset: <http://localhost:8089> — `admin` / value of `SUPERSET_PASSWORD` in `.env`
- Kestra: <http://localhost:8082> — `KESTRA_ADMIN_USER` / `KESTRA_ADMIN_PASSWORD`
- MLflow: <http://localhost:5002>
- Trino: <http://localhost:8090>

`cp .env.example .env` uses local development defaults. They are not production credentials and
the stack should not be exposed beyond loopback.

### Run the pipeline

Local, one stage at a time in the task image:

```bash
bash deploy/run_stage.sh ingest    --dt 2026-11-07 --report-out /app/artifacts/ingest_report.json
bash deploy/run_stage.sh conform   --report-out /app/artifacts/conform_report.json
bash deploy/run_stage.sh dbt
bash deploy/run_stage.sh features  --reference-only --report-out /app/artifacts/features_report.json
bash deploy/run_stage.sh train     --report-out /app/artifacts/train_report.json
bash deploy/run_stage.sh score     --report-out /app/artifacts/score_report.json
bash deploy/run_stage.sh monitor   --dt 2026-11-07 --gate-out /app/artifacts/gate.json
```

Run `ingest` first (the v2 flow starts at `conform` and reads the bronze rows it produced), then
deploy and run the rest through Kestra:

```bash
set -a; . ./.env; set +a
export KESTRA_USER="$KESTRA_ADMIN_USER" KESTRA_PASSWORD="$KESTRA_ADMIN_PASSWORD"
python scripts/deploy_flows.py --run
```

The Superset dashboards can be rebuilt from code with `python scripts/setup_superset.py`,
`python scripts/setup_superset_apple.py`, `python scripts/setup_superset_food.py` and
`python scripts/setup_superset_tech.py`. Each script deletes and recreates only its own slugs and
chart markers.

## Sample data

Small extracts from the verified run are in [`data/sample/`](data/sample/):

- `job_postings_sample.csv` — 60 parsed postings: all 44 salary-disclosed rows plus the 16 most
  recent non-disclosing rows. `posting_id` is the Hacker News item id.
- `job_market_daily.csv` — the six gold daily rows exactly as the dashboard reads them.

These are public Hacker News posts, not client data. No credentials, raw `.env` files, logs or
private paths are included.

## Repository map

```
flows/       Kestra flow YAML for the four lanes
dbt/         dbt project: staging, marts, star schema, schema tests
scripts/     ingestion, parsing, training, scoring, monitoring, Superset provisioning
deploy/      compose support files, stage runner, Trino catalog config, seed SQL
trino/       JDBC and REST catalog properties plus the JDBC driver
superset/    Superset config and lakehouse theme
docker/      Dockerfile for the Superset image and the shared task image
docs/        FSD, TSD, runbook, test plan, data dictionary, ADRs, learning guide
data/sample/ two CSV extracts from the running warehouse
```

## Documentation

- [docs/FSD.md](docs/FSD.md) — functional spec: actors, use cases, requirements, business rules.
- [docs/TSD.md](docs/TSD.md) — technical spec: services, storage layout, catalog, stage flow,
  orchestration, ML lifecycle, security, non-functional requirements.
- [docs/RUNBOOK.md](docs/RUNBOOK.md) — start/stop, health checks, running stages, common failures.
- [docs/TEST_PLAN.md](docs/TEST_PLAN.md) — acceptance checks and honest caveats.
- [docs/DATA_DICTIONARY.md](docs/DATA_DICTIONARY.md) — tables and columns.
- [docs/STAR-SCHEMA.md](docs/STAR-SCHEMA.md) — grains, hash keys, unknown members, SCD2 policy.
- [docs/APPLE-PRICES.md](docs/APPLE-PRICES.md) and [docs/FOOD-WEATHER.md](docs/FOOD-WEATHER.md) —
  lane-specific contracts and how to extend them.
- [docs/ADR/](docs/ADR/) — design decisions: JDBC vs REST catalog, Trino + Kestra + one task image.
- [docs/LEARNING-GUIDE.md](docs/LEARNING-GUIDE.md) — hands-on guide to checking the stack.

## Design decisions worth knowing

- **JDBC catalog over REST.** SeaweedFS's Iceberg REST catalog serves `lake` only as an S3 table
  bucket, which locks the plain S3 API that the raw bronze payloads need. `CATALOG_MODE=jdbc` gives
  one ordinary bucket for raw JSON and Iceberg data files. Both catalog configurations are kept
  under `trino/catalog/{jdbc,rest}/lake.properties`.
- **One task image.** All pipeline dependencies are baked into `lakehouse-task`, so Kestra never
  runs `pip install` at task time. `deploy/run_stage.sh` and Kestra exercise the same image.
- **The drift reference is frozen.** `gold.train_reference` is created from the training
  population and is never dbt-managed, so PSI compares like with like.
- **Dashboard provisioning is code, not clicks.** `setup_superset*.py` builds charts and dashboard
  JSON through the Superset API and links them with a POST followed by a PUT (the PUT triggers
  `set_dash_metadata`, which is what actually populates `dashboard_slices`).

## Scope and limitations

This is a local proof-of-concept, not a production platform. It runs on one machine, uses
development credentials, has no load balancer or SSO, and holds laptop-scale data. The food
weather source serves only a rolling ~1-week price window, so that series accumulates forward
rather than backfilling history. The model has more pipeline coverage than training signal. Those
limits are deliberate and documented; the goal was to make every layer inspectable and
reproducible.

## License

MIT. See [LICENSE](LICENSE).

## More

Portfolio and case studies: <https://gilangsamudra.github.io/gilangsamudra/>.
