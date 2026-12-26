"""Shared helpers for the job_market pipeline stages (namespace project01.job_market).

Every stage is a separate argparse CLI (no inline python in
the flow YAML). Runtime environment for stages is the Kestra task container (lakehouse-task
image); the stack services are reached through host.docker.internal:<published host port>
because task containers are siblings on the default bridge next to lakehouse-kestra.
"""
import datetime as dt
import hashlib
import json
import os
import re

# --- SeaweedFS S3 -----------------------------------------------------------
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://host.docker.internal:8333")
S3_ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "lakehouse")
S3_SECRET_KEY = os.environ.get("S3_SECRET_KEY", "lakehouse-secret")
S3_REGION = os.environ.get("S3_REGION", "us-east-1")
BUCKET = os.environ.get("LAKE_BUCKET", "lake")

# --- Trino -------------------------------------------------------------------
TRINO_HOST = os.environ.get("TRINO_HOST", "host.docker.internal")
TRINO_PORT = int(os.environ.get("TRINO_PORT", "8090"))
TRINO_USER = os.environ.get("TRINO_USER", "admin")
CATALOG = os.environ.get("TRINO_CATALOG", "lake")

# --- Postgres (state/serving only) ------------------------------------------
PG_HOST = os.environ.get("PG_HOST", "host.docker.internal")
PG_PORT = int(os.environ.get("PG_PORT", "5442"))
PG_USER = os.environ.get("POSTGRES_USER", "postgres")
PG_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "lakehouse_pg")
PG_DB = os.environ.get("PG_DB", "lakehouse")

# --- MLflow ------------------------------------------------------------------
MLFLOW_TRACKING_URI = os.environ.get("MLFLOW_TRACKING_URI", "http://host.docker.internal:5002")
MODEL_NAME = "hn_salary_model"
CHAMPION_ALIAS = "champion"

SCHEMAS = ("bronze", "silver", "gold")


def s3_client():
    import boto3
    from botocore.client import Config
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        region_name=S3_REGION,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def trino_connect():
    import trino
    return trino.dbapi.connect(
        host=TRINO_HOST, port=TRINO_PORT, user=TRINO_USER,
        catalog=CATALOG, schema="gold", http_scheme="http",
    )


def run_id():
    return os.environ.get("KESTRA_RUN_ID") or os.environ.get("RUN_ID") or "manual"


def as_of():
    return dt.date.today().isoformat()


def sql_str(v):
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        if isinstance(v, float) and (v != v):  # NaN
            return "NULL"
        return repr(v)
    return "'" + str(v).replace("\\", "\\\\").replace("'", "''") + "'"


def trino_query(sql, params=None):
    """Return rows as a list of dicts for a SELECT."""
    import trino
    conn = trino_connect()
    cur = conn.cursor()
    cur.execute(sql, params)
    rows = cur.fetchall()
    cols = [d[0] for d in cur.description]
    cur.close()
    conn.close()
    return [dict(zip(cols, r)) for r in rows]


def trino_execute(sql):
    conn = trino_connect()
    cur = conn.cursor()
    cur.execute(sql)
    result = cur.fetchall()
    cur.close()
    conn.close()
    return result


TRINO_RESERVED = {"year", "day", "date", "timestamp", "time", "location", "user", "role"}


def ident(name):
    """Bare identifier quoting (some gold column names are Trino reserved words)."""
    return '"' + name + '"'


def ensure_schemas():
    stmts = ["CREATE SCHEMA IF NOT EXISTS %s.%s" % (CATALOG, s) for s in SCHEMAS]
    for s in stmts:
        trino_execute(s)


_TYPE_CACHE = {}


def table_types(table):
    """Actual column types of an existing Iceberg table (cached per process).

    The MERGE must cast to the TABLE's types, not to types inferred from one batch:
    a batch where a double column happens to be NULL in every row infers varchar and
    Trino rejects the merge ("MERGE table column types don't match").
    """
    if table in _TYPE_CACHE:
        return _TYPE_CACHE[table]
    cat, sch, tbl = table.split(".")
    rows = trino_query(
        "SELECT column_name, data_type FROM %s.information_schema.columns "
        "WHERE table_schema = '%s' AND table_name = '%s'" % (cat, sch, tbl))
    _TYPE_CACHE[table] = {r["column_name"]: r["data_type"] for r in rows}
    return _TYPE_CACHE[table]


def merge_rows(table, key_cols, rows):
    """Idempotent append to an Iceberg table via MERGE on `key_cols` (WHEN NOT MATCHED only).

    A rerun of the same payloads therefore appends nothing. `rows` are dicts; every value
    is cast to the target column's declared type when the table already exists.
    """
    if not rows:
        return None
    cols = list(rows[0].keys())
    existing = table_types(table)
    # ONE type per column for the whole batch. Inferring per value made the UNION
    # mix bigint and varchar for the same column (e.g. a NULL or a numeric string in
    # one row, an int in another) and Trino rejects it with TYPE_MISMATCH.
    col_types = {}
    for c in cols:
        if c in existing:
            col_types[c] = existing[c]
            continue
        seen = {_trino_type(r.get(c)) for r in rows}
        seen.discard(None)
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
    vals = []
    for r in rows:
        vals.append("SELECT " + ", ".join(
            "CAST(%s AS %s) AS %s" % (sql_str(r.get(c)), col_types[c], ident(c))
            for c in cols))
    using = " UNION ALL ".join(vals)
    on = " AND ".join("t.%s = s.%s" % (ident(c), ident(c)) for c in key_cols)
    insert_cols = ", ".join(ident(c) for c in cols)
    insert_vals = ", ".join("s.%s" % ident(c) for c in cols)
    sql = ("MERGE INTO %s t USING (%s) s ON %s WHEN NOT MATCHED THEN INSERT (%s) VALUES (%s)"
           % (table, using, on, insert_cols, insert_vals))
    return trino_execute(sql)


def _trino_type(v):
    if v is None:
        return "varchar"
    if isinstance(v, bool):
        return "boolean"
    if isinstance(v, int):
        return "bigint"
    if isinstance(v, float):
        return "double"
    return "varchar"


def create_table(name, col_defs, if_not_exists=True):
    q = "CREATE TABLE %s ( %s )" % (name, ", ".join("%s %s" % (ident(c), t) for c, t in col_defs))
    if if_not_exists:
        q = q.replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS", 1)
    return trino_execute(q)


def write_json(path, obj):
    d = os.path.dirname(path)
    if d:
        os.makedirs(d, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, default=str)
    print("wrote %s" % path)


def sha1(s):
    return hashlib.sha1(s.encode("utf-8")).hexdigest()


HTML_TAG = re.compile(r"<[^>]+>")
WS = re.compile(r"\s+")


def clean_text(raw):
    """HN comment bodies are HTML-ish (<p>, <a>, entities)."""
    if not raw:
        return ""
    import html
    txt = html.unescape(HTML_TAG.sub(" ", raw))
    return WS.sub(" ", txt).strip()


def norm_company(c):
    if not c:
        return None
    c = clean_text(c).lower()
    c = re.sub(r"\[hiring\]|\[we.?re hiring\]|hiring", " ", c, flags=re.I)
    c = c.replace("&amp;", "&")
    c = re.sub(r"[^a-z0-9&\.\- ]", " ", c)
    c = WS.sub(" ", c).strip(" -|,.:/")
    return c or None


ROLE_BUCKETS = [
    (r"\bml\b|machine learning|deep learning|nlp|computer vision|ai engineer|data scien", "data-ml"),
    (r"data engineer|analytics engineer|bi |etl|dbt|warehouse", "data-eng"),
    (r"\bqa\b|test engineer|quality assurance", "qa"),
    (r"sre|devops|platform engineer|infrastructure|systems engineer|cloud engineer", "infra"),
    (r"security|appsec|hacking|infosec", "security"),
    (r"product manager|product owner|product design", "product"),
    (r"\bdesign|ux\b|ui designer|graphic", "design"),
    (r"marketing|growth|content|seo", "marketing"),
    (r"\bsales\b|account executive|business development|partnerships", "sales"),
    (r"\bsupport\b|customer success", "support"),
    (r"frontend|front end|react|vue|angular|javascript engineer", "swe-frontend"),
    (r"mobile|ios|android|flutter|react native", "swe-mobile"),
    (r"backend|back end|full.?stack|software engineer|developer|engineer|programmer|golang|python|rust", "swe-backend"),
    (r"analyst|data", "analytics"),
]


def role_bucket(role):
    if not role:
        return "other"
    r = role.lower()
    for pattern, bucket in ROLE_BUCKETS:
        if re.search(pattern, r):
            return bucket
    return "other"


def pct(n, d):
    return round(100.0 * n / d, 2) if d else 0.0
