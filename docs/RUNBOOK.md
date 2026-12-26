# Runbook — lakehouse-ml-platform

Scope: operating the local single-node stack. Every command below is either taken from the repo
(`README.md`, `docker-compose.yml`, `deploy/run_stage.sh`, `scripts/deploy_flows.py`,
`docker/Dockerfile.task`, `Dockerfile.superset`) or marked **suggested** where the repo has no
recorded command. Nothing here reproduces `.env` values.

## 1. Prerequisites

- Docker Engine/Desktop with Compose v2 (build log: docker 24.0.7, compose v2.23.3).
- Docker must be running; Kestra launches task containers through the host Docker socket.
- Git Bash / WSL bash on Windows for `deploy/run_stage.sh` (it uses `pwd -W` for path mapping).
- Python 3.12 on the host for `scripts/deploy_flows.py` and `scripts/setup_superset.py`
  (both are stdlib-only).
- A local `.env` created from `.env.example`; keep it out of git.
- Free host ports: 5442, 9333, 9340, 8888, 8333, 8181, 19333, 8090, 5002, 8082, 8089.
  Port 8080 must stay free because Kestra binds it inside its container (host side is 8082).

## 2. Configure

```bash
cp .env.example .env      # then edit values; never commit .env
```

Variable names only: `CATALOG_MODE`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `S3_ACCESS_KEY`,
`S3_SECRET_KEY`, `KESTRA_ADMIN_USER`, `KESTRA_ADMIN_PASSWORD`, `SUPERSET_USER`,
`SUPERSET_PASSWORD`, `SUPERSET_SECRET_KEY`. `.env.example` ships with `CATALOG_MODE=rest`, while
the shipped/verified configuration is `jdbc` (README, ACCEPTANCE, flow label); set `jdbc` unless you
are re-testing the REST path.

## 3. Build the local images

```bash
docker build -f docker/Dockerfile.task -t lakehouse-task:1.1.0 .
docker build -f Dockerfile.superset   -t lakehouse-superset:4.1.2 .
```

The task image bakes every stage dependency (no runtime pip install). Kestra tasks reference
`lakehouse-task:1.1.0`; `deploy/run_stage.sh` uses the same image.

## 4. Start and stop

```bash
docker compose up -d          # six services
docker compose ps             # expect all healthy
docker compose stop           # stop, keep volumes
docker compose down           # remove containers/network, keep named volumes
```

Volumes: `lakehouse-pgdata`, `seaweedfs-data`, `kestra-storage`, `superset-home`. Do not remove them
unless you intend to lose state; re-initialisation steps below are then required.

## 5. First-boot database and catalog init

1. `deploy/postgres/init/01-databases.sql` runs automatically on an empty Postgres volume and
   creates `kestra`, `mlflow`, `superset`, `iceberg_catalog`, `lakehouse`.
2. With `CATALOG_MODE=jdbc`, the Iceberg JDBC tables must be created once per fresh volume
   (`iceberg_tables`, `iceberg_namespace_properties`):

```bash
docker exec -i lakehouse-postgres psql -U $POSTGRES_USER -d iceberg_catalog < deploy/init_catalog.sql
```

Automating this bootstrap is **Planned**. Without it, every lake query fails with
`relation "iceberg_tables" does not exist`.

## 6. Health checks

```bash
docker compose ps
docker inspect --format '{{.State.Health.Status}}' lakehouse-postgres lakehouse-seaweedfs \
  lakehouse-trino lakehouse-mlflow lakehouse-kestra lakehouse-superset
```

Per-service probes (as defined in compose):

| Service | Probe | Expected |
|---|---|---|
| postgres | `pg_isready -U <user>` | accepting connections |
| seaweedfs | `wget -q -O /dev/null http://localhost:9333/cluster/status` | `IsLeader:true` |
| trino | `curl -fsS http://localhost:8080/v1/info` | JSON with `starting:false` |
| mlflow | `urllib.request.urlopen('http://localhost:5000/health')` | 200 |
| kestra | `curl -fsS http://localhost:8081/health` (management port) | 200; `/health` on 8080 is 404 |
| superset | `curl -fsS http://localhost:8088/health` | 200 |

Loopback endpoints: Trino UI `http://127.0.0.1:8090`, MLflow `http://127.0.0.1:5002`, Kestra
`http://127.0.0.1:8082`, Superset `http://127.0.0.1:8089`, SeaweedFS master
`http://127.0.0.1:9333`.

## 7. Run stages locally

```bash
bash deploy/run_stage.sh ingest   --dt 2026-11-07 --report-out /app/artifacts/ingest_report.json
bash deploy/run_stage.sh conform  --report-out /app/artifacts/conform_report.json
bash deploy/run_stage.sh features --report-out /app/artifacts/features_report.json
bash deploy/run_stage.sh train    --report-out /app/artifacts/train_report.json
bash deploy/run_stage.sh score    --report-out /app/artifacts/score_report.json
bash deploy/run_stage.sh monitor  --dt 2026-11-07 --gate-out /app/artifacts/gate.json
```

The wrapper sources `.env`, adds `host.docker.internal`, mounts `scripts/` and `artifacts/`, and
runs the stage in `lakehouse-task:1.1.0`. Stages are independent CLIs; order matters (ingest ->
conform -> features -> train -> score -> monitor).

## 8. Run through Kestra

```bash
set -a; . ./.env; set +a
export KESTRA_USER="$KESTRA_ADMIN_USER" KESTRA_PASSWORD="$KESTRA_ADMIN_PASSWORD"
python scripts/deploy_flows.py --run
```

This uploads namespace files under `scripts/`, renders `__PLACEHOLDER__` credentials into the
flow, pushes `project01.job_market.job_market_pipeline`, triggers an execution and polls to a
terminal state. Exit non-zero means the flow did not reach SUCCESS/WARNING. There is no schedule:
rerun the command (or use the UI) for each run — scheduling is **Planned**.

Expected shape of a good run (measured): execution state SUCCESS, six tasks SUCCESS in order
ingest, conform, features, train, score, monitor.

## 9. Provision the dashboard

```bash
python scripts/setup_superset.py          # create/refresh database, datasets, 4 charts, dashboard
python scripts/setup_superset.py --check  # print entity counts, change nothing
```

Dashboard slug `job-market-lakehouse`; connection `trino://admin@trino:8080/lake`. Rerunning is
idempotent (the script deletes and recreates its own dashboard/charts).

## 10. Common failures

| Symptom | Cause | Fix |
|---|---|---|
| A service won't start, "port is already allocated" | 8080 held by another stack (Kestra owns container 8080) | Confirm remaps: volume 9340, Trino 8090; free host ports 5442/9333/etc. |
| `relation "iceberg_tables" does not exist` | JDBC catalog tables missing on a fresh volume | Apply `deploy/init_catalog.sql` (§5) |
| Trino boot fails on an unknown catalog property | Trino 484 renamed `fs.native-s3.enabled` -> `fs.s3.enabled`; unknown props fail boot | Keep the shipped `lake.properties` unchanged |
| SeaweedFS fatal: "both certFile and keyFile are required" | `-s3.key.file` is the TLS key, not the identities file | Use `-s3.config=...` (compose already does) |
| SeaweedFS fatal: duplicate accessKey | Two identities share one access key | Keep one identity in `deploy/seaweedfs/s3.json` |
| `score.py` hangs retrying chunks | MLflow artifact proxy answers ranged GET with 200 + full body | Resolve alias, load from the `s3://` source (shipped behavior) |
| Kestra task: "Unable to find S3_ACCESS_KEY" | `{{ envs.X }}` is allowlist-filtered | Deploy with `deploy_flows.py` (renders placeholders) |
| Kestra `/health` 404 / 401 | Health lives on management port 8081 in-container | Use `:8081/health` (compose healthcheck does) |
| Flow shows task SUCCESS but execution FAILED | Flow-level `outputs` referencing custom task outputs | Keep only outputFiles-based outputs (current flow) |
| Training AUC ~0.5 | 44 labels / 292 postings; <5 company groups -> degraded split | Data-volume issue, not a regression; see TEST_PLAN |
| Docker Desktop stops responding (API 500s) | Docker daemon died mid-run | Restart Docker Desktop; containers come back, rerun the stage |
| `psql` command inside postgres needs a database | Default connects to `postgres` db | `docker exec -i lakehouse-postgres psql -U <user> -d lakehouse` (**suggested**) |

## 11. Logs

- Compose service logs: `docker compose logs -f <service>`.
- Stage reports from local runs: `artifacts/*_report.json`, `artifacts/*_run.log`,
  `artifacts/gate.json` (git-ignored).
- Kestra: UI at `http://127.0.0.1:8082` per execution/task; deploy log `artifacts/kestra_run*.log`.
- Build/verification history: `verify/verify_platform.log`, `verify/ACCEPTANCE.md`.
- Trino query failures: `docker compose logs trino`; catalog boot errors appear there first.

## 12. Backup and restore — Planned

No backup, restore, retention or disaster-recovery procedure is implemented. Current durable state
is split between `lakehouse-pgdata` (Postgres: catalog, Kestra, MLflow backend, Superset metadata,
serving), `seaweedfs-data` (raw payloads, Iceberg data files, MLflow artifacts) and
`kestra-storage`. A documented volume-snapshot/export and retention policy is **Planned**. Until
then, treat the stack as disposable local data and rebuild by rerunning the stages.

## 13. Escalation

There is no on-call rotation or alerting pipeline in this repo (**Planned**). On an unrecoverable
failure, capture `docker compose ps`, `docker compose logs <service>`, the failing stage's
`*_report.json`/log and the Kestra execution id, then escalate to the repository owner. The `errors:`
block in the flow only logs a message to the Kestra UI; it does not notify anyone.
