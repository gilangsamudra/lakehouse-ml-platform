"""Shared config for the food_weather lane (namespace project01.food_weather).

Two dictionaries are the single source of truth:

  COMMODITIES  - PIHPS commodity names, verified against the GetChartData endpoint on
                 8 Dec 2026 (each is the exact `name` the endpoint echoes back). Adding a
                 commodity is a config edit here; a name the endpoint does not recognise is
                 recorded as a failure, never zero-filled.

  REGIONS      - fixed production-centre coordinates (lat/lon) for the Open-Meteo calls.
                 One archive call per region per day; the 3-year baseline is fetched once
                 (weather backfill) and only new days are appended thereafter.

Also carries `merge_rows_compact` (the VALUES-clause MERGE helper first written for the
tech lane) so the food lane's bronze/silver MERGEs stay idempotent without touching
scripts/common.py (job_market lane).
"""
from common import ident, sql_str, table_types, trino_execute

# PIHPS commodity names (exact `com_name` values the GetChartData endpoint expects).
# Verified against the live endpoint on 8 Dec 2026. Two spec names needed correcting:
#   * "Cabai Merah Keriting " carries a TRAILING SPACE in the site's com_name and the
#     query must send it (the echoed `name` comes back trimmed) - see food_ingest.py.
#   * "Daging Ayam Ras" is listed as "Daging Ayam Ras Segar" on the site.
#   * "Kedelai Biji Kering" is no longer listed at all; replaced by the weather-sensitive
#     staple "Bawang Putih Ukuran Sedang" to keep ten commodities.
COMMODITIES = [
    "Beras Kualitas Bawah I",
    "Beras Kualitas Medium I",
    "Bawang Merah Ukuran Sedang",
    "Cabai Merah Keriting ",
    "Cabai Rawit Merah",
    "Telur Ayam Ras Segar",
    "Daging Ayam Ras Segar",
    "Gula Pasir Lokal",
    "Minyak Goreng Curah",
    "Bawang Putih Ukuran Sedang",
]

# Production centres -> fixed coordinates (spec section 2.B).
REGIONS = [
    {"region": "Brebes",      "lat": -6.87, "lon": 108.89, "crop": "shallots/chili"},
    {"region": "Karawang",    "lat": -6.31, "lon": 107.33, "crop": "rice"},
    {"region": "Ngawi",       "lat": -7.40, "lon": 111.44, "crop": "rice"},
    {"region": "Malang",      "lat": -7.98, "lon": 112.63, "crop": "vegetables/apples"},
    {"region": "Deli Serdang","lat":  3.42, "lon":  98.67, "crop": "vegetables"},
    {"region": "Makassar",    "lat": -5.15, "lon": 119.43, "crop": "rice/maize"},
]


# --- MERGE helper (food lane) ------------------------------------------------
# Identical to the tech lane's merge_rows_compact: emit the batch as a single VALUES
# clause (one ValuesNode -> ~5 stages) rather than a UNION ALL of bare SELECTs (one
# ValuesNode per row -> QUERY_HAS_TOO_MANY_STAGES once the target is non-empty).
def _value_type(v):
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
