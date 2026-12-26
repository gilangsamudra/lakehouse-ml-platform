# ADR-001: Iceberg catalog — JDBC on Postgres instead of the REST catalog

- Status: Accepted (shipped mode `CATALOG_MODE=jdbc`)
- Date: 2026-11-07
- Deciders: platform owner (local single-node lane `project01.job_market`)
- Related: `docs/TSD.md` §4, `docs/FSD.md` FR-001..FR-006

## Context

The lane must satisfy two requirements at once:

1. Bronze must keep the **raw Algolia story JSON verbatim** at
   `s3://lake/bronze/hn_hiring/dt=<date>/story_<id>.json` (plain S3 PUT).
2. Trino must write and read **Iceberg** tables (`bronze`, `silver`, `gold`) whose data files
   also live in the `lake` bucket on SeaweedFS.

Two catalog implementations were available. The first choice was SeaweedFS's built-in Iceberg
REST catalog on `:8181` (`trino/catalog/rest/lake.properties`, `iceberg.catalog.type=rest`,
OAuth2 client-credentials using the S3 access/secret keys). It was proven end to end: CREATE
SCHEMA, CREATE TABLE, INSERT and SELECT all worked through Trino.

However, SeaweedFS serves its REST catalog only for an S3 **table bucket**. Creating `lake` as a
table bucket made the catalog answer correctly, but a table bucket **locks the plain S3 API** of
that bucket — even GetObject returned AccessDenied. That directly breaks requirement 1: the
pipeline could no longer PUT raw bronze payloads into `s3://lake/bronze/...`.

The alternative was the Iceberg **JDBC catalog**, with bookkeeping tables in Postgres database
`iceberg_catalog` while data files remain in SeaweedFS. Both catalog property files exist in the
repo; `CATALOG_MODE` selects which one Trino mounts.

## Decision

Ship **JDBC** (`trino/catalog/jdbc/lake.properties`) as the default catalog for the `lake`
bucket, and keep the REST properties file in the repo as a proven, documented alternative.

The `lake` bucket stays a normal S3 bucket, so raw bronze JSON and Iceberg data files coexist
under one bucket. Catalog metadata is transactional in Postgres.

## Consequences

Positive:

- Both raw payloads and Iceberg data files live in the same ordinary bucket; no table-bucket lock.
- Postgres provides transactional catalog updates and a queryable metadata store.
- Catalog metadata is backed up with the rest of Postgres state (backup itself **Planned**).

Negative:

- Trino's Iceberg plugin needs the Postgres JDBC driver inside its isolated plugin classloader; the
  jar is vendored at `trino/jdbc-driver/` and mounted into the image.
- Trino 484 does **not** create the JDBC catalog tables on first use (there is no
  `iceberg.jdbc-catalog.initialize-on-first-use`; passing it fails boot). The tables must be created
  by `deploy/init_catalog.sql`, applied manually per fresh Postgres volume — bootstrap automation
  is **Planned**.
- Postgres is now on the critical path for every table operation; a Postgres outage stops the
  warehouse, not just orchestration/registry.
- Switching back to REST requires `CATALOG_MODE=rest` plus a Trino recreate, and is only usable if
  bronze payloads are stored outside the table bucket.

## Alternatives considered

1. **REST catalog (SeaweedFS `:8181`)** — proven functionally, rejected because table-bucket
   semantics lock the plain S3 API used for raw bronze writes.
2. **REST catalog with a separate bucket for raw payloads** (e.g. `raw`) — not implemented; would
   split the "one bucket" design and require flow/script changes.
3. **Hadoop-style catalog (filesystem metadata)** — not evaluated in this repo; no evidence in the
   build log.
4. **JDBC catalog (chosen)** — keeps one normal bucket while giving transactional metadata.
