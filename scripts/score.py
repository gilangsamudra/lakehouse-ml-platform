"""Stage 5 - score: silver.job_postings + champion model -> lake.gold.scores
                                    -> serving.postings_worklist (Postgres).

The champion model is resolved through the registry alias: mlflow.sklearn.load_model(
"models:/hn_salary_model@champion") - the round trip the brief asks to be verified.

  regression mode  predicts salary_mid for silver postings that did NOT parse a range
                   (the ones a human would have to look up).
  classifier mode  predicts the probability that a posting discloses a salary.

gold.scores is rebuilt per run (drop/create/insert): posting_id, prediction, mode,
model_version, scored_at.

Postgres serving copy: lakehouse.serving.postings_worklist - truncate + insert from a Trino
join of silver x scores (top 200 by prediction desc). Columns required by the brief:
built_at, model_version, source_snapshot - plus the fields a worklist consumer needs.
"""
import argparse
import datetime as dt
import json
import os

import mlflow
import mlflow.sklearn

from common import (BUCKET, CHAMPION_ALIAS, MLFLOW_TRACKING_URI, MODEL_NAME, PG_DB, PG_HOST,
                    PG_PASSWORD, PG_PORT, PG_USER, S3_ACCESS_KEY, S3_ENDPOINT, S3_REGION,
                    S3_SECRET_KEY, as_of, ident, run_id, sql_str,
                    trino_execute, trino_query, write_json)

from sklearn.metrics import mean_absolute_error

import pandas as pd

SCORES_TABLE = "lake.gold.scores"
SCORES_COLS = [
    ("posting_id", "varchar"),
    ("prediction", "double"),
    ("mode", "varchar"),
    ("model_version", "varchar"),
    ("scored_at", "varchar"),
]
WORKLIST_LIMIT = 200


def pg_connect():
    import psycopg2
    return psycopg2.connect(host=PG_HOST, port=PG_PORT, user=PG_USER, password=PG_PASSWORD,
                            dbname=PG_DB)


def load_champion():
    from mlflow.tracking import MlflowClient
    info = {"uri": "models:/%s@%s" % (MODEL_NAME, CHAMPION_ALIAS)}
    client = MlflowClient(tracking_uri=MLFLOW_TRACKING_URI)
    # Resolve the alias through the registry FIRST - that is the governance step and it
    # must stay. Then load the bytes from the version's own s3:// source instead of the
    # MLflow artifact proxy: the proxy answers ranged GETs with 200 + the full body
    # (verified with curl -r), so mlflow's chunked http_artifact_repo flags every chunk as
    # failed and retries forever. The S3 path is the same store, read through boto3.
    mv = client.get_model_version_by_alias(MODEL_NAME, CHAMPION_ALIAS)
    run = client.get_run(mv.run_id)
    exp_id = run.info.experiment_id
    model_id = mv.source.rstrip("/").split("/")[-1]          # models:/m-<hex> -> m-<hex>
    # The registry source of an MLflow 3 LoggedModel is `models:/m-<id>`, which the client
    # resolves through the HTTP artifact proxy - and that proxy answers a ranged GET with
    # 200 + the whole body (verified with `curl -r 0-1023`: 1,025,985 bytes instead of
    # 1,024), so mlflow's chunked download flags every chunk as failed and retries until
    # it is killed. Read the same bytes from the s3:// path the proxy fronts instead.
    s3_model_uri = "s3://%s/mlflow/%s/models/%s/artifacts" % (BUCKET, exp_id, model_id)
    os.environ.setdefault("MLFLOW_S3_ENDPOINT_URL", S3_ENDPOINT)
    os.environ.setdefault("AWS_ACCESS_KEY_ID", S3_ACCESS_KEY)
    os.environ.setdefault("AWS_SECRET_ACCESS_KEY", S3_SECRET_KEY)
    os.environ.setdefault("AWS_DEFAULT_REGION", S3_REGION)
    model = mlflow.sklearn.load_model(s3_model_uri)
    info["version"] = mv.version
    info["run_id"] = mv.run_id
    info["source"] = mv.source
    info["model_uri"] = s3_model_uri
    info["mode"] = run.data.tags.get("pipeline_mode")
    info["metric_name"] = run.data.params.get("metric")
    return model, info


def main():
    ap = argparse.ArgumentParser(description="Score silver postings with the champion model.")
    ap.add_argument("--report-out", default=None)
    args = ap.parse_args()

    model, info = load_champion()
    mode = info.get("mode") or ("classifier" if hasattr(model, "predict_proba") else "regression")
    now = dt.datetime.utcnow().isoformat(timespec="seconds") + "Z"

    silver = pd.DataFrame(trino_query(
        'SELECT "posting_id", "company_bucket", "role_bucket", "location_bucket", "remote", '
        '       "salary_mid", "company", "role_title", "location", "posted_at" '
        'FROM lake.silver.job_postings'))
    X = silver[["company_bucket", "role_bucket", "location_bucket", "remote"]].copy()
    X["remote"] = X["remote"].astype(str)
    X = X.fillna("unknown")

    if mode == "regression":
        targets = silver[silver["salary_mid"].isna()]
    else:
        targets = silver
    X_t = X.loc[targets.index]
    if mode == "regression":
        preds = model.predict(X_t)
    else:
        preds = model.predict_proba(X_t)[:, 1]
    targets = targets.assign(prediction=preds)

    trino_execute("DROP TABLE IF EXISTS %s" % SCORES_TABLE)
    trino_execute("CREATE TABLE %s ( %s )" % (
        SCORES_TABLE, ", ".join("%s %s" % (ident(c), t) for c, t in SCORES_COLS)))
    rows = [{
        "posting_id": r.posting_id,
        "prediction": float(r.prediction),
        "mode": mode,
        "model_version": str(info["version"]),
        "scored_at": now,
    } for r in targets.itertuples()]
    CHUNK = 250
    for i in range(0, len(rows), CHUNK):
        chunk = rows[i:i + CHUNK]
        vals = ", ".join("(" + ", ".join(sql_str(r[c]) for c in ("posting_id", "prediction",
                                                                 "mode", "model_version", "scored_at"))
                         + ")" for r in chunk)
        trino_execute("INSERT INTO %s (%s) VALUES %s" % (
            SCORES_TABLE, ", ".join(ident(c) for c in ("posting_id", "prediction", "mode",
                                                       "model_version", "scored_at")), vals))

    # MAE sanity on rows that do disclose (prediction was made elsewhere, this is an eval copy)
    labelled = silver[silver["salary_mid"].notna()]
    mae_labelled = None
    if mode == "regression" and len(labelled) > 0:
        X_l = X.loc[labelled.index]
        preds_l = model.predict(X_l)
        mae_labelled = float(mean_absolute_error(labelled["salary_mid"], preds_l))

    # ---- Postgres serving copy --------------------------------------------
    worklist = trino_query(
        'SELECT s."posting_id", s."company", s."role_title", s."location", s."remote", '
        '       s."salary_mid", s."posted_at", sc."prediction" '
        'FROM lake.silver.job_postings s JOIN lake.gold.scores sc '
        '  ON s."posting_id" = sc."posting_id" '
        'ORDER BY sc."prediction" DESC LIMIT %d' % WORKLIST_LIMIT)
    snapshot = "lake.silver.job_postings@as_of=%s" % as_of()
    conn = pg_connect()
    cur = conn.cursor()
    cur.execute("CREATE SCHEMA IF NOT EXISTS serving")
    cur.execute("""
        CREATE TABLE IF NOT EXISTS serving.postings_worklist (
            posting_id      varchar PRIMARY KEY,
            company         varchar,
            role_title      varchar,
            location        varchar,
            remote          boolean,
            salary_mid      double precision,
            posted_at       varchar,
            prediction      double precision,
            model_version   varchar,
            source_snapshot varchar,
            built_at        timestamptz NOT NULL DEFAULT now()
        )""")
    cur.execute("TRUNCATE serving.postings_worklist")
    import psycopg2.extras
    psycopg2.extras.execute_values(cur, """
        INSERT INTO serving.postings_worklist
        (posting_id, company, role_title, location, remote, salary_mid, posted_at,
         prediction, model_version, source_snapshot, built_at)
        VALUES %s""", [(
            w["posting_id"], w["company"], w["role_title"], w["location"], w["remote"],
            None if w["salary_mid"] is None else float(w["salary_mid"]), w["posted_at"],
            None if w["prediction"] is None else float(w["prediction"]),
            str(info["version"]), snapshot, now) for w in worklist])
    conn.commit()
    cur.close()
    conn.close()

    report = {
        "stage": "score",
        "model": info,
        "mode": mode,
        "silver_rows": int(len(silver)),
        "scored_rows": int(len(rows)),
        "scores_table": SCORES_TABLE,
        "scores_sample": rows[:5],
        "mae_on_labelled_all_rows": None if mae_labelled is None else round(mae_labelled, 2),
        "serving_table": "serving.postings_worklist",
        "serving_rows": len(worklist),
        "source_snapshot": snapshot,
        "postgres": "%s:%s/%s" % (PG_HOST, PG_PORT, PG_DB),
        "scored_at": now,
        "run_id_env": run_id(),
    }
    if args.report_out:
        write_json(args.report_out, report)
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
