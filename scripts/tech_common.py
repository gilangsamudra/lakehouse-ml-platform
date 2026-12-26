"""Shared config for the tech_signals lane (namespace project01.tech_signals).

The TECHNOLOGY dictionary is the single source of truth: adding a technology is a config
edit here. Each tech maps to at most one PyPI package and one npm package (a tech can have
both ecosystems, or neither). Languages that are not distributed through PyPI/npm — rust,
go, java, kotlin, swift, terraform, and the `python` language itself — have no download
series and are mention-only (they still count in HN hiring mentions, just not in the
lead-lag correlation).

Package choice is the canonical download proxy per ecosystem, all verified reachable (see
artifacts/tech-build.log):
  * pypi  `overall?mirrors=false` returns ~6 months of daily data (181 points).
  * npm   `range/<start>:<end>/<pkg>` returns ~18 months (549 points; the API clamps the
          start to 2025-06-08).
"""
import re

# tech -> {"pypi": <package>|None, "npm": <package>|None}
TECHNOLOGIES = {
    "python":     {"pypi": None,              "npm": None},
    "typescript": {"pypi": None,              "npm": "typescript"},
    "react":      {"pypi": None,              "npm": "react"},
    "vue":        {"pypi": None,              "npm": "vue"},
    "angular":    {"pypi": None,              "npm": "@angular/core"},
    "kubernetes": {"pypi": "kubernetes",      "npm": "@kubernetes/client-node"},
    "docker":     {"pypi": "docker",          "npm": "dockerode"},
    "terraform":  {"pypi": None,              "npm": None},
    "rust":       {"pypi": None,              "npm": None},
    "go":         {"pypi": None,              "npm": None},
    "java":       {"pypi": None,              "npm": None},
    "kotlin":     {"pypi": None,              "npm": None},
    "swift":      {"pypi": None,              "npm": None},
    "spark":      {"pypi": "pyspark",         "npm": None},
    "airflow":    {"pypi": "apache-airflow",  "npm": None},
    "dbt":        {"pypi": "dbt-core",        "npm": None},
    "pytorch":    {"pypi": "torch",           "npm": None},
    "tensorflow": {"pypi": "tensorflow",      "npm": "@tensorflow/tfjs"},
    "pandas":     {"pypi": "pandas",          "npm": None},
    "fastapi":    {"pypi": "fastapi",         "npm": None},
    "django":     {"pypi": "django",          "npm": None},
    "nodejs":     {"pypi": None,              "npm": "node"},
    "graphql":    {"pypi": "graphql-core",    "npm": "graphql"},
    "kafka":      {"pypi": "kafka-python",    "npm": "kafkajs"},
}

# order matters only for deterministic output; sort where needed by callers.
TECHS = list(TECHNOLOGIES.keys())


def download_packages():
    """Yield (ecosystem, package, tech) tuples for every configured package."""
    for tech in TECHS:
        for eco in ("pypi", "npm"):
            pkg = TECHNOLOGIES[tech].get(eco)
            if pkg:
                yield eco, pkg, tech


def mention_pattern(tech):
    """Word-boundary, case-insensitive regex for a technology name.

    `\\bkubernetes\\b` and `\\breact\\b` (but not `reactive`) — the boundary anchors are the
    whole-word rule the SPEC dictates, applied to every tech uniformly.
    """
    return re.compile(r"\b" + re.escape(tech) + r"\b", re.IGNORECASE)


# precompile once
PATTERNS = {tech: mention_pattern(tech) for tech in TECHS}


# --- MERGE helper (tech lane) ------------------------------------------------
# The shared common.merge_rows emits a `UNION ALL` of one bare `SELECT CAST(...)` per
# row. Trino plans each bare SELECT as its own ValuesNode; against a non-empty Iceberg
# target the MERGE's join fragments them into one stage each, so a 500-row batch becomes
# 505 stages and blows past query.max-stage-count (150) -> QUERY_HAS_TOO_MANY_STAGES.
# (Into an EMPTY target the same batch is 5 stages, which is why the first chunks of a
# backfill land and a later chunk fails - see artifacts/tech-build.log.)
#
# merge_rows_compact emits the batch as a single `VALUES` clause instead: one ValuesNode,
# ~5 stages regardless of batch or target size. Same idempotent WHEN-NOT-MATCHED semantics
# and the same per-column CAST to the table's declared types.
from common import ident, sql_str, table_types, trino_execute


def _value_type(v):
    """Type inference for a value (mirrors common._trino_type, kept local to the tech lane)."""
    if v is None:
        return "varchar"
    if isinstance(v, bool):
        return "boolean"
    if isinstance(v, int):
        return "bigint"
    if isinstance(v, float):
        return "double"
    return "varchar"


def merge_rows_compact(table, key_cols, rows):
    if not rows:
        return None
    cols = list(rows[0].keys())
    existing = table_types(table)
    col_types = {}
    for c in cols:
        if c in existing:
            col_types[c] = existing[c]
            continue
        seen = {_value_type(r.get(c)) for r in rows}
        if not seen:
            col_types[c] = "varchar"
        elif seen <= {"bigint"}:
            col_types[c] = "bigint"
        elif seen <= {"bigint", "double"}:
            col_types[c] = "double"
        elif seen <= {"boolean"}:
            col_types[c] = "boolean"
        else:
            col_types[c] = "varchar"
    tuples = []
    for r in rows:
        tuples.append("(" + ", ".join(
            "CAST(%s AS %s)" % (sql_str(r.get(c)), col_types[c]) for c in cols) + ")")
    values = ", ".join(tuples)
    on = " AND ".join("t.%s = s.%s" % (ident(c), ident(c)) for c in key_cols)
    insert_cols = ", ".join(ident(c) for c in cols)
    insert_vals = ", ".join("s.%s" % ident(c) for c in cols)
    sql = ("MERGE INTO %s t USING (VALUES %s) AS s(%s) ON %s "
           "WHEN NOT MATCHED THEN INSERT (%s) VALUES (%s)"
           % (table, values, ", ".join(ident(c) for c in cols), on, insert_cols, insert_vals))
    return trino_execute(sql)
