-- Iceberg JDBC catalog tables, needed by Trino 484 when CATALOG_MODE=jdbc.
--
-- Trino's iceberg connector does NOT create these on first use in 484 (there is no
-- `iceberg.jdbc-catalog.initialize-on-first-use` property; passing it fails the boot).
-- Without them every query dies with:
--   org.apache.iceberg.jdbc.UncheckedSQLException: Cannot check and eventually update SQL schema
--   Caused by: PSQLException: ERROR: relation "iceberg_tables" does not exist
--
-- Applied once per fresh volume:
--   docker exec -i lakehouse-postgres psql -U postgres -d iceberg_catalog < deploy/init_catalog.sql

CREATE TABLE IF NOT EXISTS iceberg_tables (
  catalog_name VARCHAR(255) NOT NULL,
  table_namespace VARCHAR(255) NOT NULL,
  table_name VARCHAR(255) NOT NULL,
  metadata_location VARCHAR(1000),
  previous_metadata_location VARCHAR(1000),
  PRIMARY KEY (catalog_name, table_namespace, table_name)
);

CREATE TABLE IF NOT EXISTS iceberg_namespace_properties (
  catalog_name VARCHAR(255) NOT NULL,
  namespace VARCHAR(255) NOT NULL,
  property_key VARCHAR(255),
  property_value VARCHAR(1000),
  PRIMARY KEY (catalog_name, namespace, property_key)
);
