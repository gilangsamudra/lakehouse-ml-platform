# ADR-002: Trino + Kestra + one shared task image on a single node

- Status: Accepted
- Date: 2026-11-07
- Deciders: platform owner (local single-node lane `project01.job_market`)
- Related: `docs/TSD.md` §2, §6; `docs/FSD.md` FR-015

## Context

The workload is one source, one lane and hundreds of rows (292 postings in the measured run).
It needs: a SQL engine over Iceberg, an orchestrator that runs six Python stages in order with
per-task logs, and a guarantee that a local run and an orchestrated run behave identically.

Candidate stacks:

- **Spark + Airflow** — distributed compute and a scheduler with a large operational surface
  (webserver, scheduler, workers, metadata DB; typically multi-container). Correct for large data,
  but disproportionate here and heavier to run alongside other local stacks.
- **Trino + Kestra** — Trino is a single coordinator process that queries Iceberg directly; Kestra
  standalone is one container that can launch each task as a Docker container through the mounted
  socket.
- **Scripts only (no orchestrator)** — no per-task state, no scheduling surface, no shared contract.

The build log also records practical constraints: task containers must not `pip install` at runtime
on this Kestra build, and `{{ envs.X }}` is filtered by the server's env allowlist, so credentials
are rendered into the flow at deploy time instead.

## Decision

Use **Trino** as the only SQL engine, **Kestra** (`server standalone`) as the orchestrator, and
**one shared task image** (`lakehouse-task:1.1.0`, `docker/Dockerfile.task`) for every stage. Local
runs use the *same* image via `deploy/run_stage.sh`, so a green local stage and a green Kestra task
are equivalent. Task containers are siblings on the default bridge and reach services through
`host.docker.internal:<published host port>`.

## Consequences

Positive:

- Small operational footprint: one coordinator for SQL, one orchestrator process, no cluster.
- Exactly one dependency set for all six stages; no drift between local and orchestrated runs.
- Trino's Iceberg connector gives interactive SQL to Superset and to the stage scripts.
- Per-task containers give isolated working directories and per-task logs.

Negative:

- **Single failure domain.** The host is one machine; Postgres, Trino, SeaweedFS and Kestra are
  single instances. No HA, no failover, no replication — **Planned**.
- **No high availability or zero-downtime maintenance.** Restarts interrupt runs; `restart:
  unless-stopped` only recovers the process.
- **Manual scheduling.** The flow has no `triggers:`; runs are started by `deploy_flows.py --run`
  or the UI. Scheduled runs, retries and SLA alerting are **Planned**.
- **Backfill is manual.** Ingesting earlier monthly threads requires explicit invocations; automated
  backfill is **Planned**.
- **Security trade-off.** Kestra runs as `root` and mounts the host Docker socket to launch task
  containers. This is acceptable for a loopback-bound local stack, not for production.
- **Shared-image coupling.** A dependency change rebuilds one image and affects every stage at
  once. That is intentional here (one contract), but it means stages cannot pin divergent versions.

## Alternatives considered

1. **Spark + Airflow** — rejected at this scale for operational cost and resource footprint; no
   evidence of a Spark workload requirement in the repo.
2. **Per-stage images** — rejected: duplicated dependencies and a higher chance of local/Kestra
   drift; this repo already hit runtime-install failures on the Kestra build.
3. **No orchestrator (cron/scripts)** — rejected: loses per-task state and logs; Kestra is already
   the proven local pattern.
4. **Chosen: Trino + Kestra standalone + one task image** — smallest stack that still gives SQL,
   orchestration, logs and a single reproducible contract.
