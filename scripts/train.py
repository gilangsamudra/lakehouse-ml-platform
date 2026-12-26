"""Stage 4 - train: gold.training_set -> MLflow registry (hn_salary_model).

Two modes, selected on data, never faked:

  regression  >= 150 labelled rows hold out a parsed salary midpoint
                sklearn HistGradientBoostingRegressor on categorical features
                metric  holdout_mae (lower is better)
  classifier  <  150 labelled rows: switches to a binary "discloses salary" classifier trained
                over ALL silver rows (target = salary_mid is not NULL)
                metric  holdout_auc (higher is better)
  The active mode is written into every output/report/README-facing artifact (gate.json.mode).

Split: grouped by company_bucket with GroupShuffleSplit so the same company never appears on
both sides (leakage guard). With < 5 distinct companies it degrades to a stratified random
split and says so in the report.

Registry: one MLflow run under experiment `hn_salary`; params (mode, features, split, seed),
metrics (holdout_mae or holdout_auc, rows, holdout_rows), the model artifact itself and
registered_model_name="hn_salary_model". The `champion` alias moves ONLY when the new holdout
metric strictly beats the incumbent's - a tie keeps the incumbent.
"""
import argparse
import json

import numpy as np
import pandas as pd

from common import (CATALOG, CHAMPION_ALIAS, MLFLOW_TRACKING_URI, MODEL_NAME,
                    as_of, run_id, trino_query, write_json)

FEATURES = ["company_bucket", "role_bucket", "location_bucket", "remote"]
SEED = 42
MIN_LABELLED_FOR_REGRESSION = 150


def grouped_split(df, groups_col, test_size=0.25):
    from sklearn.model_selection import GroupShuffleSplit
    if df[groups_col].nunique() >= 5:
        gss = GroupShuffleSplit(n_splits=1, test_size=test_size, random_state=SEED)
        tr, te = next(gss.split(df, groups=df[groups_col]))
        return tr, te, "%s-grouped" % groups_col
    from sklearn.model_selection import train_test_split
    tr, te = train_test_split(np.arange(len(df)), test_size=test_size, random_state=SEED)
    return tr, te, "random(degraded,<5 groups)"


def encode(train_X, test_X, other_X=None):
    """Ordinal-encode categoricals fit on train only."""
    from sklearn.preprocessing import OrdinalEncoder
    enc = OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=-1)
    enc.fit(train_X)
    out = [enc.transform(train_X), enc.transform(test_X)]
    if other_X is not None:
        out.append(enc.transform(other_X))
    return out, enc


def fetch_training():
    return pd.DataFrame(trino_query(
        'SELECT "as_of", "run_id", "posting_id", "company_bucket", "role_bucket", '
        '       "location_bucket", "remote", "posted_at", "salary_mid", "currency" '
        'FROM lake.gold.training_set'))


def fetch_silver():
    return pd.DataFrame(trino_query(
        'SELECT "posting_id", "company_bucket", "role_bucket", "location_bucket", "remote", '
        '       "salary_mid" FROM lake.silver.job_postings'))


def incumbent_metric(metric_name, higher_is_better):
    """Champion alias holdout metric via the MLflow registry; None when no alias yet."""
    import mlflow
    from mlflow.tracking import MlflowClient
    client = MlflowClient(tracking_uri=MLFLOW_TRACKING_URI)
    try:
        mv = client.get_model_version_by_alias(MODEL_NAME, CHAMPION_ALIAS)
    except Exception:
        return None, None, None
    run = client.get_run(mv.run_id)
    val = run.data.metrics.get(metric_name)
    tags = run.data.tags or {}
    return val, mv.version, {"run_id": mv.run_id, "mode": tags.get("pipeline_mode")}


def main():
    ap = argparse.ArgumentParser(description="Train the salary model and manage the registry.")
    ap.add_argument("--report-out", default=None)
    ap.add_argument("--model-out", default="model.pkl")
    args = ap.parse_args()

    import mlflow
    import mlflow.sklearn
    from sklearn.ensemble import (HistGradientBoostingClassifier,
                                  HistGradientBoostingRegressor)

    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    mlflow.set_experiment("hn_salary")

    training = fetch_training()
    silver = fetch_silver()
    n_labelled = len(training)
    mode = "regression" if n_labelled >= MIN_LABELLED_FOR_REGRESSION else "classifier"

    if mode == "regression":
        df = training.dropna(subset=["salary_mid"]).copy()
        target = "salary_mid"
        est_cls = HistGradientBoostingRegressor
        metric_name, higher_is_better = "holdout_mae", False
        X_df = df[FEATURES].copy()
        X_df["remote"] = X_df["remote"].astype(str)
    else:
        df = silver.copy()
        df["target"] = df["salary_mid"].notna().astype(int)
        target = "target"
        est_cls = HistGradientBoostingClassifier
        metric_name, higher_is_better = "holdout_auc", True
        X_df = df[FEATURES].copy()
        X_df["remote"] = X_df["remote"].astype(str)
    # Same null handling on both sides of the fence: scoring fills with "unknown",
    # so training must too or the encoder learns a category serving never sees.
    X_df = X_df.fillna("unknown")

    tr, te, split_desc = grouped_split(X_df, "company_bucket")
    y = df[target].values
    # Encoder + estimator travel together as ONE pipeline. Before this, the encoder was
    # fitted inside train() and thrown away, so the registered model received raw strings
    # at predict time and died with "could not convert string to float" - the textbook
    # training-serving skew. log_model(pipeline) makes the contract self-contained.
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import OrdinalEncoder
    model = Pipeline([
        ("encode", OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=-1)),
        ("model", est_cls(max_iter=250, learning_rate=0.08, max_depth=6, random_state=SEED)),
    ])
    model.fit(X_df.iloc[tr], y[tr])
    # AUC needs scores, not hard labels: predict() on a classifier returns 0/1 and
    # roc_auc_score then measures a coin flip's ranking power.
    preds = (model.predict_proba(X_df.iloc[te])[:, 1]
             if mode != "regression" else model.predict(X_df.iloc[te]))
    if mode == "regression":
        from sklearn.metrics import mean_absolute_error
        metric = float(mean_absolute_error(y[te], preds))
        extra = {"holdout_rmse": float(np.sqrt(((y[te] - preds) ** 2).mean()))}
    else:
        from sklearn.metrics import roc_auc_score
        metric = float(roc_auc_score(y[te], preds) if len(set(y[te])) > 1 else 0.5)
        extra = {"holdout_accuracy": float(((preds >= 0.5).astype(int) == y[te]).mean())}

    inc_val, inc_version, inc_info = incumbent_metric(metric_name, higher_is_better)

    run = mlflow.start_run(run_name="hn_salary_%s_%s" % (mode, as_of()))
    mlflow.log_params({
        "mode": mode, "model_class": model.__class__.__name__, "split": split_desc,
        "features": ",".join(FEATURES), "seed": SEED,
        "min_labelled_for_regression": MIN_LABELLED_FOR_REGRESSION,
        "training_rows": int(len(df)), "labelled_rows_bronze": n_labelled,
        "target": target, "metric": metric_name, "metric_direction": "min" if not higher_is_better else "max",
    })
    mlflow.log_metrics({
        metric_name: metric,
        "rows": float(len(df)),
        "holdout_rows": float(len(te)),
        "labelled_rows": float(n_labelled),
        **extra,
    })
    mlflow.set_tags({"pipeline_mode": mode, "lane": "job_market", "project": "01"})
    # MLflow >= 3.17 serialises sklearn with skops and refuses models containing
    # types outside its trust list. HistGradientBoosting* stores its predictors as
    # sklearn.ensemble._hist_gradient_boosting.predictor.TreePredictor; we trained it
    # ourselves in this process, so trusting exactly that type is the narrow fix.
    _trusted = ["sklearn.ensemble._hist_gradient_boosting.predictor.TreePredictor"]
    mlflow.sklearn.log_model(model, name="model", registered_model_name=MODEL_NAME,
                             skops_trusted_types=_trusted)

    beats = inc_val is None or (metric > inc_val if higher_is_better else metric < inc_val)
    champion_changed = False
    from mlflow.tracking import MlflowClient
    client = MlflowClient(tracking_uri=MLFLOW_TRACKING_URI)
    if beats:
        vers = [v for v in client.search_model_versions("name='%s'" % MODEL_NAME)
                if v.run_id == run.info.run_id]
        if vers:
            client.set_registered_model_alias(MODEL_NAME, CHAMPION_ALIAS, vers[0].version)
            champion_changed = True
            new_version = vers[0].version
        else:
            new_version = inc_version
    else:
        new_version = inc_version

    model_version = new_version
    report = {
        "stage": "train",
        "mode": mode,
        "metric_name": metric_name,
        "metric": round(metric, 5) if metric is not None else None,
        "metric_direction": "min" if not higher_is_better else "max",
        "extra_metrics": {k: round(v, 5) for k, v in extra.items()},
        "training_rows": int(len(df)),
        "holdout_rows": int(len(te)),
        "labelled_rows_bronze": n_labelled,
        "split": split_desc,
        "run_id": run.info.run_id,
        "model_name": MODEL_NAME,
        "model_version": str(model_version),
        "incumbent": {
            "version": inc_version,
            "metric": None if inc_val is None else round(float(inc_val), 5),
            "info": inc_info,
        },
        "champion_changed": champion_changed,
        "beat_incumbent": bool(beats),
        "tracking_uri": MLFLOW_TRACKING_URI,
        "run_id_env": run_id(),
    }

    import pickle
    with open(args.model_out, "wb") as f:
        pickle.dump({"model": model, "mode": mode, "features": FEATURES,
                     "metric_name": metric_name, "metric": metric}, f)

    mlflow.end_run()
    if args.report_out:
        write_json(args.report_out, report)
    # scripts-plugin custom-output marker -> {{ outputs.train.outputs.mode }}, outputs.metric
    print('::{"outputs":{"mode":%s,"metric":%s,"version":%s,"champion_changed":%s}}::' % (
        json.dumps(mode), json.dumps(round(metric, 5)), json.dumps(str(model_version)),
        json.dumps(champion_changed)))
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
