"""Stage 2 - conform: bronze -> two silver tables.

  lake.silver.food_prices_daily   (price_date, commodity, price_idr_per_kg)
      a projection of bronze.food_prices_raw, one row per (commodity, day). The reported
      `price_nominal` is carried straight through as `price_idr_per_kg`; the reported unit
      (kg / liter / butir) is preserved in bronze.denomination, not collapsed here.

  lake.silver.weather_daily       (weather_date, region, precip_mm, tmax_c, tmin_c)
      a projection of bronze.weather_raw, one row per (region, day).

Both silver tables are rebuilt wholesale each run (DROP + CREATE + insert), so a rerun is
naturally idempotent and a resumed backfill never leaves stale aggregates. The bronze layer
already dedups to one row per (commodity|region, day) via _hash, so the silver grain is exact.
"""
import argparse
import json

from common import (create_table, ensure_schemas, run_id, trino_execute,
                    trino_query, write_json)
from food_common import merge_rows_compact

PRICES_TABLE = "lake.silver.food_prices_daily"
PRICES_COLS = [
    ("price_date", "varchar"),
    ("commodity", "varchar"),
    ("price_idr_per_kg", "double"),
]

WEATHER_TABLE = "lake.silver.weather_daily"
WEATHER_COLS = [
    ("weather_date", "varchar"),
    ("region", "varchar"),
    ("precip_mm", "double"),
    ("tmax_c", "double"),
    ("tmin_c", "double"),
]


def _rebuild(table, cols, key_cols, rows):
    trino_execute("DROP TABLE IF EXISTS %s" % table)
    create_table(table, cols)
    CHUNK = 200
    for i in range(0, len(rows), CHUNK):
        merge_rows_compact(table, key_cols, rows[i:i + CHUNK])


def main():
    ap = argparse.ArgumentParser(description="Conform food prices + weather into silver.")
    ap.add_argument("--dt", default=None, help="report date (informational)")
    ap.add_argument("--report-out", default=None, help="write a summary JSON here")
    args = ap.parse_args()

    ensure_schemas()
    rid = run_id()

    price_rows = []
    for r in trino_query(
            'SELECT "dt", "commodity", "price_nominal" FROM lake.bronze.food_prices_raw'):
        if r["price_nominal"] is None or r["dt"] is None or r["commodity"] is None:
            continue
        price_rows.append({
            "price_date": r["dt"],
            "commodity": r["commodity"],
            "price_idr_per_kg": float(r["price_nominal"]),
        })

    weather_rows = []
    for r in trino_query(
            'SELECT "dt", "region", "precip_mm", "tmax_c", "tmin_c" '
            'FROM lake.bronze.weather_raw'):
        if r["dt"] is None or r["region"] is None:
            continue
        weather_rows.append({
            "weather_date": r["dt"],
            "region": r["region"],
            "precip_mm": float(r["precip_mm"]) if r["precip_mm"] is not None else None,
            "tmax_c": float(r["tmax_c"]) if r["tmax_c"] is not None else None,
            "tmin_c": float(r["tmin_c"]) if r["tmin_c"] is not None else None,
        })

    _rebuild(PRICES_TABLE, PRICES_COLS, ["price_date", "commodity"], price_rows)
    _rebuild(WEATHER_TABLE, WEATHER_COLS, ["weather_date", "region"], weather_rows)

    report = {
        "stage": "conform",
        "dt": args.dt,
        "price_rows": len(price_rows),
        "price_commodities": len({r["commodity"] for r in price_rows}),
        "price_days": len({r["price_date"] for r in price_rows}),
        "weather_rows": len(weather_rows),
        "weather_regions": len({r["region"] for r in weather_rows}),
        "weather_days": len({r["weather_date"] for r in weather_rows}),
        "run_id": rid,
    }
    if args.report_out:
        write_json(args.report_out, report)
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
