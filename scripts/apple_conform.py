"""Stage 2 - conform: lake.bronze.apple_price_raw -> silver.

Two silver tables, matching the SPEC:
  * lake.silver.apple_skus                 - one row per SKU, upserted on sku.
      Config (chip/cores/ram/ssd/color/connectivity) parsed from product_name first,
      then the family `variants[].attribute[]` block (read from the raw config.json the
      ingest stage wrote to S3) as the fallback. connectivity comes ONLY from the
      attribute[] block. launch_price_idr is the first observed price.
  * lake.silver.apple_price_observations  - insert-only, MERGE on _hash (reuses the
      bronze _hash, so it is idempotent with bronze).

--rebuild drops and recreates both silver tables from every bronze row. Default is an
incremental MERGE (new hashes / new skus only), and marks previously-active SKUs that
did not appear in the latest bronze snapshot as inactive.
"""
import argparse
import datetime as dt
import json
import re
from collections import OrderedDict

from apple_common import build_config, json_loads_maybe, product_line, upsert_rows
from common import (BUCKET, as_of, create_table, ensure_schemas, merge_rows, run_id,
                    s3_client, sql_str, trino_execute, trino_query, write_json)

SKU_TABLE = "lake.silver.apple_skus"
OBS_TABLE = "lake.silver.apple_price_observations"

SKU_COLS = [
    ("sku", "varchar"),
    ("family_slug", "varchar"),
    ("product_line", "varchar"),
    ("chip", "varchar"),
    ("cpu_cores", "integer"),
    ("gpu_cores", "integer"),
    ("ram_gb", "integer"),
    ("ssd_gb", "integer"),
    ("color", "varchar"),
    ("connectivity", "varchar"),
    ("url", "varchar"),
    ("launch_price_idr", "bigint"),
    ("first_seen_at", "varchar"),
    ("last_seen_at", "varchar"),
    ("is_active", "boolean"),
]

OBS_COLS = [
    ("observed_at", "varchar"),
    ("observed_date", "varchar"),
    ("sku", "varchar"),
    ("price_idr", "bigint"),
    ("availability", "varchar"),
    ("is_promo", "boolean"),
    ("source", "varchar"),
    ("_hash", "varchar"),
    ("_ingested_at", "varchar"),
    ("_run_id", "varchar"),
]

CFG_RE = re.compile(r"bronze/apple_prices/dt=([^/]+)/family=([^/]+)/config\.json$")


def list_keys(prefix):
    s3 = s3_client()
    keys, token = [], None
    while True:
        kwargs = {"Bucket": BUCKET, "Prefix": prefix}
        if token:
            kwargs["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kwargs)
        for obj in resp.get("Contents", []):
            keys.append(obj["Key"])
        if resp.get("IsTruncated"):
            token = resp.get("NextContinuationToken")
        else:
            break
    return keys


def read_json_key(key):
    s3 = s3_client()
    obj = s3.get_object(Bucket=BUCKET, Key=key)
    return json.loads(obj["Body"].read().decode("utf-8"))


def load_attrs_map():
    """sku -> family attribute[] dict, from the latest config.json per family in S3."""
    attrs_map = {}
    family_cfg = {}
    for k in list_keys("bronze/apple_prices/"):
        m = CFG_RE.match(k)
        if m:
            family_cfg.setdefault(m.group(2), []).append((m.group(1), k))
    for fam, entries in family_cfg.items():
        entries.sort()                       # latest dt last (YYYY-MM-DD sorts)
        _dt, key = entries[-1]
        try:
            data = read_json_key(key)
        except Exception as exc:
            print("config read failed %s: %s" % (key, exc))
            continue
        for v in (data.get("variants") or []):
            sku = str(v.get("sku"))
            a = {x.get("attribute_label"): x.get("value") for x in (v.get("attribute") or [])}
            if sku:
                attrs_map[sku] = a
    return attrs_map


def _first_non_null(seq):
    return next((x for x in seq if x is not None), None)


def main():
    ap = argparse.ArgumentParser(description="Conform bronze apple prices into silver.")
    ap.add_argument("--dt", default=as_of(), help="partition date for the report")
    ap.add_argument("--rebuild", action="store_true",
                    help="DESTRUCTIVE: DROP and recreate both silver tables from all bronze rows.")
    ap.add_argument("--report-out", default=None, help="write a summary JSON here")
    args = ap.parse_args()

    ensure_schemas()
    if args.rebuild:
        trino_execute("DROP TABLE IF EXISTS %s" % OBS_TABLE)
        trino_execute("DROP TABLE IF EXISTS %s" % SKU_TABLE)
    create_table(SKU_TABLE, SKU_COLS)
    create_table(OBS_TABLE, OBS_COLS)

    attrs_map = load_attrs_map()
    bronze = trino_query(
        "SELECT \"observed_at\", \"dt\", \"family_slug\", \"sku\", \"url\", \"price_idr\", "
        "\"availability\", \"product_name\", \"config_label\", \"payload_json\", \"_hash\" "
        "FROM lake.bronze.apple_price_raw ORDER BY \"dt\", \"observed_at\"")

    now = dt.datetime.utcnow().isoformat(timespec="seconds") + "Z"
    rid = run_id()

    # --- observations (insert-only, one per bronze row, reuse bronze _hash) -------
    obs_rows, seen_obs = [], set()
    for r in bronze:
        if r["_hash"] in seen_obs:
            continue
        seen_obs.add(r["_hash"])
        payload = json_loads_maybe(r.get("payload_json"))
        special = payload.get("special_price") if isinstance(payload, dict) else None
        price = r.get("price_idr")
        is_promo = bool(special is not None and price is not None and special < price)
        obs_rows.append({
            "observed_at": r["observed_at"], "observed_date": r["dt"], "sku": r["sku"],
            "price_idr": price, "availability": r["availability"], "is_promo": is_promo,
            "source": "ibox", "_hash": r["_hash"], "_ingested_at": now, "_run_id": rid,
        })

    # --- skus (one row per sku) + price-change detection ---------------------------
    grouped = OrderedDict()
    for r in bronze:
        grouped.setdefault(r["sku"], []).append(r)

    sku_rows, price_changes, parse_failures = [], [], []
    for sku, rows in grouped.items():
        ordered = sorted(rows, key=lambda x: (x["dt"], x["observed_at"]))
        product_name = _first_non_null(r.get("product_name") for r in ordered)
        cfg = build_config(product_name, attrs_map.get(sku))
        if cfg.get("chip") is None and cfg.get("ram_gb") is None:
            parse_failures.append({"sku": sku, "product_name": product_name})
        first, last = ordered[0], ordered[-1]
        sku_rows.append({
            "sku": sku, "family_slug": first["family_slug"],
            "product_line": product_line(first["family_slug"]),
            "chip": cfg.get("chip"), "cpu_cores": cfg.get("cpu_cores"),
            "gpu_cores": cfg.get("gpu_cores"), "ram_gb": cfg.get("ram_gb"),
            "ssd_gb": cfg.get("ssd_gb"), "color": cfg.get("color"),
            "connectivity": cfg.get("connectivity"), "url": last["url"],
            "launch_price_idr": first["price_idr"], "first_seen_at": first["dt"],
            "last_seen_at": last["dt"], "is_active": True,
        })
        for prev, cur in zip(ordered, ordered[1:]):
            if prev["price_idr"] != cur["price_idr"]:
                price_changes.append({
                    "sku": sku, "from": prev["price_idr"], "to": cur["price_idr"],
                    "date": cur["dt"],
                })

    existing_skus = set() if args.rebuild else {
        e["sku"] for e in trino_query('SELECT "sku" FROM %s' % SKU_TABLE)}
    new_skus = [s for s in sku_rows if s["sku"] not in existing_skus]

    existing_obs = set() if args.rebuild else {
        e["_hash"] for e in trino_query('SELECT "_hash" FROM %s' % OBS_TABLE)}
    new_obs = [o for o in obs_rows if o["_hash"] not in existing_obs]

    CHUNK = 200
    for i in range(0, len(sku_rows), CHUNK):
        upsert_rows(SKU_TABLE, ["sku"], sku_rows[i:i + CHUNK])
    for i in range(0, len(new_obs), CHUNK):
        merge_rows(OBS_TABLE, ["_hash"], new_obs[i:i + CHUNK])

    # SKUs that stopped appearing in the latest snapshot are no longer active.
    if not args.rebuild and sku_rows:
        trino_execute("UPDATE %s SET is_active = false WHERE is_active = true AND sku NOT IN (%s)"
                      % (SKU_TABLE, ", ".join(sql_str(s["sku"]) for s in sku_rows)))

    total_skus = (trino_query('SELECT count(*) AS n FROM %s' % SKU_TABLE) or [{}])[0].get("n", 0)

    report = {
        "stage": "conform",
        "dt": args.dt,
        "skus": total_skus,
        "new_skus": len(new_skus),
        "observations": len(new_obs),
        "price_changes": price_changes,
        "parse_failures": parse_failures,
        "run_id": rid,
    }
    if args.report_out:
        write_json(args.report_out, report)
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
