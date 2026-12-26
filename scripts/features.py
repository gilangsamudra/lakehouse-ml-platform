"""Stage 3 - features: silver.job_postings -> lake.gold.

gold.job_market_daily : one row per posting-day (gold is derived; rebuilt wholesale each run):
                        postings, postings_with_salary, remote_share, top_locations (map),
                        role_mix (map).

gold.training_set     : labelled rows (salary_mid parsed) only, with as_of = run date stamped on
                        every row, plus the model feature columns (company_bucket, role_bucket,
                        location_bucket, remote). The training stage reads exactly this, and the
                        monitoring stage compares silver distributions against it.

Phase 2: job_market_daily and training_set moved to dbt (dbt/models/marts). This script keeps
the same default behaviour for backward compatibility, but the pipeline now calls it with
--reference-only, which refreshes ONLY gold.train_reference (the frozen drift-gate snapshot
taken at train time) and leaves the dbt-owned tables untouched.
"""
import argparse
import collections
import datetime as dt
import json

from common import (as_of, ident, run_id, trino_execute, trino_query, write_json)

DAILY_TABLE = "lake.gold.job_market_daily"
TRAINING_TABLE = "lake.gold.training_set"
# The population the model actually trained on (classifier mode trains on every silver
# row, regression only on labelled ones), frozen at train time. The drift gate compares
# against THIS, not against the labelled subset: comparing 44 labelled rows with 291
# current rows reports a 0.32 PSI that is the filter, not a change in the world.
REFERENCE_TABLE = "lake.gold.train_reference"

REFERENCE_COLS = [
    ("as_of", "varchar"),
    ("run_id", "varchar"),
    ("company_bucket", "varchar"),
    ("role_bucket", "varchar"),
    ("location_bucket", "varchar"),
    ("remote", "boolean"),
    ("target", "double"),
]

DAILY_COLS = [
    ("posting_day", "varchar"),           # yyyy-mm-dd (posting date)
    ("postings", "bigint"),
    ("postings_with_salary", "bigint"),
    ("remote_share", "double"),
    ("top_locations", "map(varchar,bigint)"),
    ("role_mix", "map(varchar,bigint)"),
    ("as_of", "varchar"),
]
TRAINING_COLS = [
    ("as_of", "varchar"),
    ("run_id", "varchar"),
    ("posting_id", "varchar"),
    ("company_bucket", "varchar"),
    ("role_bucket", "varchar"),
    ("location_bucket", "varchar"),
    ("remote", "boolean"),
    ("posted_at", "varchar"),
    ("salary_mid", "double"),
    ("currency", "varchar"),
]


def top_n(counter, n):
    return dict(counter.most_common(n))


def insert_literal_rows(table, cols, rows):
    """INSERT INTO ... VALUES with literal rows (gold volumes here are small)."""
    CHUNK = 200
    for i in range(0, len(rows), CHUNK):
        chunk = rows[i:i + CHUNK]
        vals = ", ".join("(" + ", ".join(_lit(r[c]) for c in cols) + ")" for r in chunk)
        trino_execute("INSERT INTO %s (%s) VALUES %s" % (
            table, ", ".join(ident(c) for c in cols), vals))
    return len(rows)


def _lit(v):
    from common import sql_str
    if isinstance(v, dict):
        keys = ", ".join(sql_str(k) for k in v) or "NULL"
        vals = ", ".join(sql_str(x) for x in v.values()) or "NULL"
        return "map(ARRAY[%s], ARRAY[%s])" % (keys, vals)
    return sql_str(v)


def main():
    ap = argparse.ArgumentParser(description="Build gold aggregates and the training set.")
    ap.add_argument("--report-out", default=None)
    ap.add_argument("--reference-only", action="store_true",
                    help="Create/refresh ONLY gold.train_reference from silver; leave "
                         "job_market_daily and training_set untouched (they are dbt-owned "
                         "since Phase 2).")
    args = ap.parse_args()

    silver = trino_query(
        'SELECT "posting_id", "company_bucket", "role_bucket", "location_bucket", "remote", '
        '       "posted_at", "salary_mid", "currency" FROM lake.silver.job_postings')

    by_day = collections.defaultdict(list)
    for r in silver:
        day = r.get("posted_at") or "unknown"
        by_day[day].append(r)

    daily_rows = []
    for day, rs in sorted(by_day.items()):
        n = len(rs)
        n_sal = sum(1 for r in rs if r.get("salary_mid") is not None)
        n_rem = sum(1 for r in rs if r.get("remote"))
        daily_rows.append({
            "posting_day": day,
            "postings": n,
            "postings_with_salary": n_sal,
            "remote_share": round(n_rem / n, 4) if n else 0.0,
            "top_locations": top_n(collections.Counter(
                r.get("location_bucket") or "unknown" for r in rs), 10),
            "role_mix": top_n(collections.Counter(
                r.get("role_bucket") or "other" for r in rs), 10),
            "as_of": as_of(),
        })

    labelled = [r for r in silver if r.get("salary_mid") is not None]
    rid = run_id()
    training_rows = [{
        "as_of": as_of(),
        "run_id": rid,
        "posting_id": r["posting_id"],
        "company_bucket": r.get("company_bucket") or "unknown",
        "role_bucket": r.get("role_bucket") or "other",
        "location_bucket": r.get("location_bucket") or "unknown",
        "remote": bool(r.get("remote")),
        "posted_at": r.get("posted_at"),
        "salary_mid": r.get("salary_mid"),
        "currency": r.get("currency"),
    } for r in labelled]

    # gold is derived: rebuild wholesale (drop leaves the old Iceberg data files in place on
    # SeaweedFS - accepted for this single-lane repo; a production lane would use snapshots).
    #
    # Since Phase 2 job_market_daily and training_set are owned by dbt; --reference-only
    # refreshes just the frozen drift reference and leaves the dbt-owned tables alone.
    if not args.reference_only:
        trino_execute("DROP TABLE IF EXISTS %s" % DAILY_TABLE)
        trino_execute("CREATE TABLE %s ( %s )" % (
            DAILY_TABLE, ", ".join("%s %s" % (ident(c), t) for c, t in DAILY_COLS)))
        insert_literal_rows(DAILY_TABLE, [c for c, _ in DAILY_COLS], daily_rows)

        trino_execute("DROP TABLE IF EXISTS %s" % TRAINING_TABLE)
        trino_execute("CREATE TABLE %s ( %s )" % (
            TRAINING_TABLE, ", ".join('%s %s' % (ident(c), t) for c, t in TRAINING_COLS)))
        insert_literal_rows(TRAINING_TABLE, [c for c, _ in TRAINING_COLS], training_rows)

    # Frozen reference for the drift gate: every row the model can train on, with the
    # same feature columns training consumes and the label the classifier derives.
    reference_rows = [{
        "as_of": as_of(),
        "run_id": rid,
        "company_bucket": r.get("company_bucket") or "unknown",
        "role_bucket": r.get("role_bucket") or "other",
        "location_bucket": r.get("location_bucket") or "unknown",
        "remote": bool(r.get("remote")),
        "target": 1.0 if r.get("salary_mid") is not None else 0.0,
    } for r in silver]
    trino_execute("DROP TABLE IF EXISTS %s" % REFERENCE_TABLE)
    trino_execute("CREATE TABLE %s ( %s )" % (
        REFERENCE_TABLE, ", ".join('%s %s' % (ident(c), t) for c, t in REFERENCE_COLS)))
    insert_literal_rows(REFERENCE_TABLE, [c for c, _ in REFERENCE_COLS], reference_rows)

    report = {
        "stage": "features",
        "reference_only": bool(args.reference_only),
        "silver_rows": len(silver),
        "daily_rows": len(daily_rows),
        "labelled_rows": len(labelled),
        "labelled_share": round(len(labelled) / len(silver), 4) if silver else 0.0,
        "reference_rows": len(reference_rows),
        "top_days": sorted(by_day.keys())[:5],
        "gold_daily_table": DAILY_TABLE,
        "gold_training_table": TRAINING_TABLE,
        "gold_reference_table": REFERENCE_TABLE,
        "as_of": as_of(),
        "run_id": rid,
    }
    if args.report_out:
        write_json(args.report_out, report)
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
