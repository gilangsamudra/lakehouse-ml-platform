# Star schema (gold)

A Kimball-style star on top of the existing lakehouse. Trino + Iceberg remain the
platform; dbt owns the models. The star is additive: the existing marts
(`job_market_daily`, `training_set`, `train_reference`) and the bronze/silver layers are
untouched.

- Models: `dbt/models/star/`
- Snapshot: `dbt/snapshots/dim_company_snapshot.sql` -> `lake.gold.dim_company_history` (prod)
- Materialisation: all star models are tables (`dbt_project.yml`, `models.lakehouse.star`)

## Grain of every table

| Table | Materialisation | Grain |
|---|---|---|
| `star/dim_date` | table | One row per calendar day, `min(posted_at) - 30 days` .. `max(posted_at) + 365 days` inclusive (401 rows today). |
| `company_snapshot_src` | table | One row per parsed `company_bucket` in silver (178 rows). Snapshot input only. |
| `dim_company_history` (snapshot) | snapshot | One row per SCD2 **version** of a `company_bucket` (178 current rows today, 0 expired). |
| `star/dim_company` | table | One row per **current** SCD2 version (`dbt_valid_to is null`) plus one unknown member (179 rows today). |
| `star/dim_role` | table | One row per parsed `role_bucket` (13 categories) plus one unknown member (14 rows). |
| `star/dim_location` | table | One row per parsed `location_bucket` plus one unknown member (106 rows). |
| `star/dim_remote` | table | Three rows: `true`, `false`, and one unknown member. |
| `star/fct_postings` | table | One row per posting / `posting_id` (292 rows). |
| `star/fct_salary_disclosure` | table | One row per posting with `salary_mid is not null` (44 rows). |

## Key strategy

Every surrogate key is a deterministic md5 hash of the natural key, rendered as lowercase
hex `varchar`:

```sql
lower(to_hex(md5(to_utf8(coalesce(natural_key, 'unknown'))))) as <entity>_key
```

| Dimension | Natural key | Unknown member (`is_unknown = true`) |
|---|---|---|
| `dim_date` | calendar day (`date_key` is the integer `yyyymmdd`, not hashed) | n/a |
| `dim_company` | `company_bucket` | `company_bucket = 'unknown'`, `company_name = 'unknown'` |
| `dim_role` | `role_bucket` | `role_bucket = 'unknown'` |
| `dim_location` | `location_bucket` | `location_bucket = 'unknown'` |
| `dim_remote` | boolean as `'true'` / `'false'` | `remote_value = NULL`, `remote_label = 'Unknown'` |

Facts resolve every foreign key the same way: `coalesce(bucket, 'unknown')` then hash, so a
fact key is **never NULL** and always joins a member. Missing attributes land on the
explicit unknown member (flagged `is_unknown = true`); they are never disguised as a real
company, role or location, and no real member is invented to absorb them. Today 113 of 292
postings have an unparsed `company_bucket` and therefore join the `unknown` company member.

## dim_company SCD2 policy

- Source: `star/company_snapshot_src.sql` (one row per parsed `company_bucket`, with
  `company_name = min(company)`, `first_seen`, `last_seen`, `posting_count`).
- Snapshot: `dbt/snapshots/dim_company_snapshot.sql`, `unique_key = company_bucket`,
  `strategy = check`, `check_cols = ['company_name']`, `alias = dim_company_history`.
- **What starts a new version:** a change in `company_name` for the same `company_bucket`.
  Changes to `first_seen`, `last_seen` or `posting_count` alone are refreshed on the
  current row and do **not** open a new version (they are not check columns).
- **How current is chosen:** the current version is the row with `dbt_valid_to is null`.
  Expired versions keep their `dbt_valid_from` .. `dbt_valid_to` window.
- `dim_company` publishes only the current slice plus the unknown member, exposing
  `valid_from`, `valid_to` and `is_current`. The singular test
  `star_dim_company_one_current` asserts at most one current row per `company_key`.
- In the `prod` target the history table is `lake.gold.dim_company_history`; in `dev` it is
  `lake.gold_dev.dim_company_history`, matching the rest of the project.

## Text ERD

```
                         +--------------+
                         |  dim_date    |
                         |--------------|
                         | date_key PK  |<-----------+
                         | date_day     |            |
                         | year/quarter |            |
                         | month/...    |            |
                         +--------------+            |
                                                     |
  +----------------+        +------------------+     |
  | dim_company    |        |  fct_postings    |     |
  |----------------|        |------------------|     |
  | company_key PK |<-------| company_key  FK  |     |
  | company_bucket |        | role_key     FK  |-----+----+
  | company_name   |        | location_key FK  |     |    |
  | valid_from/to  |        | remote_key   FK  |     |    |
  | is_current     |        | date_key     FK  |-----+    |
  | is_unknown     |        | posting_id (deg) |          |
  +----------------+        | salary_min/max   |          |
                            | salary_mid       |          |
                            | is_salary_...    |          |
                            +------------------+          |
                                    ^                     |
                                    |                     |
                       +----------------------+           |
                       | fct_salary_disclosure|           |
                       |----------------------|           |
                       | posting_id (grain)   |           |
                       | date_key        FK   |-----------+   (to dim_date)
                       | company_key     FK   |
                       | role_key        FK   |-----------+--> dim_role
                       | location_key    FK   |-----------+--> dim_location
                       | salary_mid/min/max   |
                       | currency             |
                       +----------------------+

  dim_role (role_key PK) <--- fct_postings.role_key, fct_salary_disclosure.role_key
  dim_location (location_key PK) <--- fct_postings.location_key, fct_salary_disclosure.location_key
  dim_remote (remote_key PK) <--- fct_postings.remote_key
```

## Example analytical queries

### 1. Top companies by postings

Unknown is excluded so the ranking is over real companies (the unknown member is the 113
unparsed postings and would otherwise top the list).

```sql
select c.company_name, c.company_bucket, count(*) as postings
from lake.gold.fct_postings f
join lake.gold.dim_company c on f.company_key = c.company_key
where not c.is_unknown
group by 1, 2
order by postings desc, company_name
limit 10;
-- top row: Odoo / odoo / 2
```

### 2. Salary by role

```sql
select r.role_bucket,
       r.role_label,
       count(*)                    as postings,
       round(avg(s.salary_mid), 2) as avg_mid,
       min(s.salary_min)           as min_sal,
       max(s.salary_max)           as max_sal
from lake.gold.fct_salary_disclosure s
join lake.gold.dim_role r on s.role_key = r.role_key
group by 1, 2
order by postings desc, role_bucket;
-- includes swe-backend (19 postings, avg midpoint ~156,888)
```

### 3. Monthly trend

```sql
select d.year, d.month, d.month_name,
       count(*)             as postings,
       count(f.salary_mid)  as with_salary
from lake.gold.fct_postings f
join lake.gold.dim_date d on f.date_key = d.date_key
group by 1, 2, 3
order by 1, 2;
-- 2026 / 11 / November / 292 / 44
```

## Honest coverage note

**The dimensions are only as good as the parse.** Silver parse coverage today:

| Field | Parsed | Coverage |
|---|---|---|
| company | 179 / 292 | **61%** |
| role (`role_title`) | 138 / 292 | **47%** |
| location | 148 / 292 | **51%** |

Consequences visible in the star:

- 113 postings have no parsed company and join the `unknown` company member. They are not
  redistributed or hidden.
- `role_bucket` is always populated, but `other` is the catch-all (184 of 292 postings);
  the 47% figure is the `role_title` parse rate, not a missing-bucket rate.
- 144 postings have no parsed location and join the `unknown` location member.
- Salary is disclosed for 44 of 292 postings (15%); `fct_salary_disclosure` reflects
  exactly those rows.

## Trino 484 note

Trino 484 has no `initcap()` function. `dim_role.role_label` therefore capitalises each
whitespace/hyphen-separated token with an equivalent `split`/`transform`/`array_join`
expression (e.g. `swe-backend` -> `Swe Backend`). This is the closest working design; no
behaviour is faked.
