"""Stage 6 - monitor: drift gate (writes artifacts gate.json, always exits 0).

Gate inputs
  reference : lake.gold.training_set  (the rows the champion trained on, as_of stamped)
  current   : lake.silver.job_postings

PSI (population stability index, computed by hand - no external drift package):
  categorical features [remote, role_bucket, company_bucket, location_bucket]
      PSI over the category share distribution (union of categories, share floor 1e-6).
  numeric feature      [salary_mid]
      5 quantile bins from the labelled reference rows, PSI over bin shares of
      current labelled rows.
  psi_max = max over features; drifted_features = [f for f where psi > psi_max threshold].

Metric: when the champion is a regression and there are newly labelled silver rows (rows that
conformed AFTER the training as_of), the champion predicts them and we score MAE. metric_delta
= metric - the training run's own holdout_mae.

Decision: the task NEVER fails the run on a breach - it writes
  artifacts/monitoring/gate.json  = {as_of, mode, psi_max, drifted_features, metric,
                                     metric_delta, breach, thresholds}
(also copied to s3://lake/artifacts/monitoring/dt=<dt>/gate.json for durability) and exits 0.
The decision lives in the artifact; the next promotion/serve decision reads it.
"""
import argparse
import datetime as dt
import json

import numpy as np
import pandas as pd

from common import (BUCKET, MLFLOW_TRACKING_URI, MODEL_NAME, as_of, run_id, s3_client,
                    trino_query, write_json)

PSI_MAX_THRESHOLD = 0.2          # classic "major shift" cut-off
METRIC_DELTA_REL = 0.20          # allow +20% holdout-mae degradation before breach
CATEGORICAL_FEATURES = ["remote", "role_bucket", "company_bucket", "location_bucket"]
NUMERIC_FEATURES = ["salary_mid"]


def psi_categorical(ref, cur, floor=1e-6):
    cats = sorted(set(ref.dropna().unique()) | set(cur.dropna().unique()))
    if not cats:
        return 0.0
    r_share = (ref.value_counts(normalize=True).reindex(cats).fillna(0.0) + floor)
    c_share = (cur.value_counts(normalize=True).reindex(cats).fillna(0.0) + floor)
    return float(np.sum((c_share - r_share) * np.log(c_share / r_share)))


def psi_numeric(ref, cur, bins=5, floor=1e-6):
    ref = ref.dropna()
    cur = cur.dropna()
    if len(ref) < 10 or len(cur) < 10:
        return 0.0  # not enough labelled data to bin meaningfully
    edges = np.unique(np.quantile(ref, np.linspace(0, 1, bins + 1)))
    if len(edges) < 3:
        return 0.0
    edges[0], edges[-1] = -np.inf, np.inf
    r = np.histogram(ref, bins=edges)[0] / len(ref) + floor
    c = np.histogram(cur, bins=edges)[0] / len(cur) + floor
    return float(np.sum((c - r) * np.log(c / r)))


def champion_metric():
    from mlflow.tracking import MlflowClient
    client = MlflowClient(tracking_uri=MLFLOW_TRACKING_URI)
    try:
        mv = client.get_model_version_by_alias(MODEL_NAME, "champion")
    except Exception:
        return None
    run = client.get_run(mv.run_id)
    name = run.data.params.get("metric")
    val = run.data.metrics.get(name)
    return {"model_version": mv.version, "run_id": mv.run_id, "metric_name": name,
            "training_metric": None if val is None else float(val),
            "mode": run.data.tags.get("pipeline_mode")}


def main():
    ap = argparse.ArgumentParser(description="Drift/quality gate - writes gate.json, never fails.")
    ap.add_argument("--dt", default=as_of(), help="partition/date label for the gate artifact")
    ap.add_argument("--gate-out", default="gate.json", help="gate.json path (Kestra output file)")
    ap.add_argument("--s3-copy", default=None, help="also PUT gate.json here, e.g. artifacts/monitoring/dt=.../gate.json")
    args = ap.parse_args()

    # Drift reference = the frozen training population (gold.train_reference), not the
    # labelled subset. Fall back to training_set only if the reference table is absent.
    try:
        reference = pd.DataFrame(trino_query(
            'SELECT "as_of", "company_bucket", "role_bucket", "location_bucket", '
            '       "remote", "target" FROM lake.gold.train_reference'))
        reference_table = "lake.gold.train_reference"
    except Exception:
        reference = pd.DataFrame(trino_query(
            'SELECT "as_of", "posting_id", "company_bucket", "role_bucket", "location_bucket", '
            '       "remote", "posted_at", "salary_mid" FROM lake.gold.training_set'))
        reference_table = "lake.gold.training_set"
    training = pd.DataFrame(trino_query(
        'SELECT "as_of", "posting_id", "company_bucket", "role_bucket", "location_bucket", '
        '       "remote", "posted_at", "salary_mid" FROM lake.gold.training_set'))
    silver = pd.DataFrame(trino_query(
        'SELECT "posting_id", "company_bucket", "role_bucket", "location_bucket", "remote", '
        '       "salary_mid", "posted_at" FROM lake.silver.job_postings'))

    psi = {}
    for f in CATEGORICAL_FEATURES:
        psi[f] = psi_categorical(reference[f].fillna("unknown"), silver[f].fillna("unknown"))
    for f in NUMERIC_FEATURES:
        psi[f] = psi_numeric(reference[f], silver[f]) if f in reference else 0.0

    champ = champion_metric()
    metric, metric_delta, mode = None, None, None
    if champ:
        mode = champ["mode"]
        # "newly labelled" = silver rows that disclose a salary but were not in the
        # training set (conformed after the last training run or newly parsed)
        known_ids = set(training["posting_id"]) if not training.empty else set()
        newly = silver[(silver["salary_mid"].notna()) & (~silver["posting_id"].isin(known_ids))]
        if mode == "regression" and len(newly):
            try:
                import mlflow.sklearn
                model = mlflow.sklearn.load_model("models:/%s@champion" % MODEL_NAME)
                X = newly[["company_bucket", "role_bucket", "location_bucket", "remote"]].copy()
                X["remote"] = X["remote"].astype(str)
                X = X.fillna("unknown")
                metric = float(np.mean(np.abs(model.predict(X) - newly["salary_mid"].values)))
                if champ["training_metric"]:
                    metric_delta = round(metric - champ["training_metric"], 4)
            except Exception as exc:                     # a broken champion must not kill the gate
                metric = None
                print("metric computation skipped: %r" % exc)

    psi_max = max(psi.values()) if psi else 0.0
    drifted = sorted([f for f, v in psi.items() if v > PSI_MAX_THRESHOLD])
    metric_breach = metric_delta is not None and metric_delta > METRIC_DELTA_REL * (
        champ["training_metric"] or 1.0)
    breach = bool(psi_max > PSI_MAX_THRESHOLD or metric_breach)

    gate = {
        "as_of": as_of(),
        "dt": args.dt,
        "mode": mode or (champ or {}).get("mode"),
        "psi_max": round(psi_max, 4),
        "psi_by_feature": {k: round(v, 4) for k, v in sorted(psi.items(), key=lambda kv: -kv[1])},
        "drifted_features": drifted,
        "metric": None if metric is None else round(metric, 4),
        "metric_name": (champ or {}).get("metric_name"),
        "metric_delta": None if metric_delta is None else round(metric_delta, 4),
        "breach": breach,
        "thresholds": {
            "psi_max": PSI_MAX_THRESHOLD,
            "metric_delta_rel": METRIC_DELTA_REL,
        },
        "reference": {
            "table": reference_table,
            "as_of": None if reference.empty else str(reference["as_of"].max()),
            "rows": int(len(reference)),
        },
        "current": {
            "table": "lake.silver.job_postings",
            "rows": int(len(silver)),
        },
        "champion_model_version": (champ or {}).get("model_version"),
        "run_id": run_id(),
        "generated_at": dt.datetime.utcnow().isoformat(timespec="seconds") + "Z",
    }
    write_json(args.gate_out, gate)
    if args.s3_copy:
        s3_client().put_object(Bucket=BUCKET, Key=args.s3_copy,
                               Body=json.dumps(gate, indent=2, default=str).encode("utf-8"),
                               ContentType="application/json")
        print("copied gate.json to s3://%s/%s" % (BUCKET, args.s3_copy))
    # scripts-plugin custom-output marker -> {{ outputs.monitor.outputs.gate }} (flow output)
    print('::{"outputs":{"gate":%s}}::' % json.dumps(gate, default=str).replace("\n", " "))
    print(json.dumps(gate, indent=2, default=str))


if __name__ == "__main__":
    main()
