-- lakehouse-ml-platform: creates the four databases the stack needs.
-- Runs once, on first boot of an empty Postgres data volume.
-- Postgres here is STATE ONLY (Kestra repository+queue, MLflow backend, Superset metadata,
-- Iceberg bookkeeping when CATALOG_MODE=jdbc) plus the small derived serving.postings_worklist
-- copy. Bronze/silver/gold never land here - they are Iceberg tables on SeaweedFS queried by Trino.
SELECT 'CREATE DATABASE kestra'         WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'kestra')\gexec
SELECT 'CREATE DATABASE mlflow'         WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'mlflow')\gexec
SELECT 'CREATE DATABASE superset'       WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'superset')\gexec
SELECT 'CREATE DATABASE iceberg_catalog' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'iceberg_catalog')\gexec
-- serving.postings_worklist (built by scripts/score.py) lives in this one
SELECT 'CREATE DATABASE lakehouse'      WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'lakehouse')\gexec
