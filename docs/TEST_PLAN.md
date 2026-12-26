# Test Plan — lakehouse-ml-platform

Maps the 15 checks in `verify/ACCEPTANCE.md` (measured 2026-11-07) to test IDs. Expected values are
from that acceptance table. Commands are the suggested reproductions: the acceptance document
records results but not the exact shell lines, so where a command is not stored in the repo it is
labelled **suggested**. Tests assume the stack is running and `.env` is loaded for CLI calls.

Trino queries below use the bundled CLI (**suggested**):

```bash
docker exec lakehouse-trino /usr/lib/trino/bin/trino \
  --catalog lake --schema gold --execute "SELECT count(*) FROM job_market_daily"
```

## 1. Acceptance mapping

| ID | Check (ACCEPTANCE #) | Command | Expected |
|---|---|---|---|
| T-01 | All six services healthy (#1) | `docker compose ps` | postgres, seaweedfs, trino, mlflow, kestra, superset all `healthy` (6/6) |
| T-02 | `lake` catalog lists medallion schemas (#2) | `docker exec lakehouse-trino /usr/lib/trino/bin/trino --execute "SHOW SCHEMAS FROM lake"` | `bronze`, `silver`, `gold` (plus `information_schema`, `system`) |
| T-03 | Bronze holds raw payload as rows (#3) | `... --execute "SELECT count(*) FROM lake.bronze.hn_comments"` | 292 rows; story 50338728, "Ask HN: Who is hiring? (November 2026)" |
| T-04 | Silver conforms them (#4) | `... --execute "SELECT count(*) FROM lake.silver.job_postings"` | 292 rows |
| T-05 | Gold daily mart (#5) | `... --execute "SELECT count(*) FROM lake.gold.job_market_daily"` | 6 rows (one per posting day) |
| T-06 | Training set labelled only (#6) | `... --execute "SELECT count(*) FROM lake.gold.training_set"` | 44 rows (15.1% of postings) |
| T-07 | Frozen drift reference (#7) | `... --execute "SELECT count(*) FROM lake.gold.train_reference"` | 292 rows (= silver population) |
| T-08 | Scores written (#8) | `... --execute "SELECT count(*) FROM lake.gold.scores"` | 292 rows (= silver population) |
| T-09 | MLflow run + registry (#9) | **suggested**: `curl -s "http://127.0.0.1:5002/api/2.0/mlflow/registered-models/get?name=hn_salary_model"` then `curl -s "http://127.0.0.1:5002/api/2.0/mlflow/registered-models/alias?name=hn_salary_model&alias=champion"` | model `hn_salary_model` version 4 registered; experiment `hn_salary`; alias `champion` resolves; model loads from its `s3://` source and predicts 292 rows |
| T-10 | Postgres serving copy (#10) | `docker exec lakehouse-postgres psql -U $POSTGRES_USER -d lakehouse -c "SELECT count(*), max(model_version) FROM serving.postings_worklist"` | 200 rows, `model_version` 4 |
| T-11 | Drift gate artifact (#11) | `cat artifacts/gate.json` (or read the Kestra `gate.json` output) | `breach=false`, `psi_max=0.0`; reference `gold.train_reference` (292) vs current silver (292) |
| T-12 | Real Kestra execution (#12) | `python scripts/deploy_flows.py --run` | execution (e.g. `5cHBKIgOJmdj0bhBJymdJU`, revision 4): ingest, conform, features, train, score, monitor all SUCCESS; flow state SUCCESS |
| T-13 | Superset reads through Trino (#13) | Open dashboard / POST `/api/v1/chart/data` on `gold.job_market_daily`; or `python scripts/setup_superset.py --check` for entity counts | chart query returns 6 rows; first row `{"posting_day":"2026-11-03","postings":82}` |
| T-14 | Dashboard provisioned (#14) | `python scripts/setup_superset.py --check` | dashboard `job-market-lakehouse` id 1 present; 4 charts (1-4) |
| T-15 | Existing stacks untouched (#15) | `docker ps --format '{{.Names}}'` | other local stacks still running; 0 changes |

## 2. Supporting checks (recommended, not in the acceptance table)

| ID | Check | Command | Expected |
|---|---|---|---|
| T-16 | Ingest idempotency | Rerun `bash deploy/run_stage.sh ingest --dt <same-date> --report-out /app/artifacts/ingest_report.json`, then recount bronze | bronze count unchanged; rerun inserts 0 new rows |
| T-17 | Conform idempotency | Rerun conform, then recount silver | silver count unchanged; `rows_newly_inserted` = 0 |
| T-18 | Gate never fails | `bash deploy/run_stage.sh monitor --dt <date> --gate-out /app/artifacts/gate.json; echo $?` | exit code 0 even when `breach` would be true; assert on artifact, not exit |
| T-19 | Local == orchestrated image | Inspect `deploy/run_stage.sh` and flow `containerImage` | both `lakehouse-task:1.1.0` |
| T-20 | Raw payload exists | **suggested**: `docker exec lakehouse-seaweedfs wget -qO- http://localhost:8333/lake/bronze/hn_hiring/dt=2026-11-07/story_50338728.json` (auth may be required) | 372,631-byte story JSON |

## 3. Known caveats

1. **The model is not predictive.** Classifier holdout AUC **0.506** (chance) on **73 holdout
   rows**; accuracy **0.904** is the majority class. The grouped split degraded to
   `random(degraded,<5 groups)` because only four company buckets have more than one posting.
   This is a data-volume problem (292 postings, 44 labels), not a pipeline defect.
2. **Parse coverage is thin.** Salary parsed on **15.1%** (44/291 manual run), location on
   **3.8%**, remote true 37.5%. Company and role parsed 0% on that run. Unparsed values are NULL by
   design; do not treat them as zeros.
3. **291 vs 292 rows.** `artifacts/gate.json` and the stage reports (`ingest/conform/features/
   score`) come from the earlier **manual** run and show **291** rows. `verify/ACCEPTANCE.md`,
   measured after the final Kestra execution (revision 4), shows **292**. The difference is one
   posting picked up by the later ingest; both are internally consistent. Do not mix numbers from
   the two runs in one assertion.
4. **Model-version drift across artifacts.** The manual run registered/used version **2**
   (`train_report.json`, `score_report.json`, `gate.json` `champion_model_version`); the build log
   records version **3** at an intermediate point; the final acceptance records version **4**.
   Read `gate.json` together with the run that produced it.
5. **A green monitor task is not a green gate.** `monitor.py` always exits 0 by design. Assert
   `breach`/`psi_max` in the artifact.
6. **`gate.json` S3 copy is not exercised by the flow.** The script supports `--s3-copy`; the
   deployed command passes only `--dt` and `--gate-out`. The acceptance gate was read from the
   execution output file, not from `s3://lake/artifacts/monitoring/...`.
7. **No Kestra trigger.** T-12 is a manual trigger, not a schedule; scheduled runs are **Planned**.
8. **Image tags.** MLflow (v3.17.1) and Superset (4.1.2) are pinned; Trino, Kestra and SeaweedFS use
   `latest`, so a pull can change behavior. Record `docker compose images` before comparing runs.
9. **`.env.example` says `CATALOG_MODE=rest`** while the shipped and verified mode is `jdbc`. Set
   `jdbc` unless deliberately re-testing the REST path (which cannot serve raw bronze PUTs).
10. **The dashboard's four charts** read `gold.job_market_daily` (three) and `gold.scores` (one);
    "Mean champion score" is a classifier probability, not a salary, in the shipped mode.
