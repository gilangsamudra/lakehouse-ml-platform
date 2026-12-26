"""Superset configuration for the lakehouse stack (local dev shape).

Mounted read-only at /app/pythonpath/lakehouse_config.py; Superset loads it because
SUPERSET_CONFIG_PATH points at this file.

Everything secret comes from the environment (.env via compose) - nothing is hard-coded.
"""

import os

# --- metadata database -------------------------------------------------------
# Superset's own state (dashboards, charts, users) lives in lakehouse-postgres, database
# `superset`. The lakehouse tables live in a DIFFERENT engine entirely - Trino over Iceberg
# on SeaweedFS - reached through the connection created by scripts/setup_superset.py.
_pg_user = os.environ["POSTGRES_USER"]
_pg_pass = os.environ["POSTGRES_PASSWORD"]
_pg_host = os.environ.get("SUPERSET_PG_HOST", "lakehouse-postgres")
_pg_port = os.environ.get("SUPERSET_PG_PORT", "5432")

SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://{_pg_user}:{_pg_pass}@{_pg_host}:{_pg_port}/superset"
)
SQLALCHEMY_TRACK_MODIFICATIONS = False

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

# --- local dev knobs --------------------------------------------------------
# Talisman (HTTPS/HSTS enforcement + CSP) is aimed at an internet-facing deployment. On
# 127.0.0.1:8088 over plain HTTP it would force https and break the UI, so it is off here.
TALISMAN_ENABLED = False
WTF_CSRF_ENABLED = True           # API automation fetches /api/v1/security/csrf_token/ explicitly
WTF_CSRF_TIME_LIMIT = None

SUPERSET_WEBSERVER_PORT = 8088
ROW_LIMIT = 100000
SQLLAB_CTAS_NO_LIMIT = False
DEFAULT_SQLLAB_LIMIT = 10000

FEATURE_FLAGS = {
    "ALERT_REPORTS": False,
    "DASHBOARD_RBAC": False,
    "ENABLE_TEMPLATE_PROCESSING": True,
    "CACHE_DEFAULT_TIMEOUT": 300,
}
SUPERSET_LOAD_EXAMPLES = False

# Gold tables are small and republished per run; caching them only hides a refresh.
DATA_CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
FILTER_STATE_CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
EXPLORE_FORM_DATA_CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}

LANGUAGES = {"en": {"flag": "us", "name": "English"}}
