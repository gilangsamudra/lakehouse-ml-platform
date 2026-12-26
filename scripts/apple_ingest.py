"""Stage 1 - ingest: iBox Apple desktop SKU pages -> bronze.

Source: iBox (ibox.co.id), a Next.js store. Two page types are read:
  A. Family page  /product/<family_slug>        -> productConfigResult.data
       {name, price, min_price, max_price, variants[].{sku, attribute[]}}.
       Variants carry NO price; the family min_price/price is the fallback for a
       configurable SKU whose per-SKU page has no productSimpleResult (Mac Studio M3 Ultra).
  B. Per-SKU page /product/<family_slug>-s<sku> -> productSimpleResult.data
       {name, sku, price (IDR int), special_price, is_preorder, stock_status}.
       Availability comes from the schema.org JSON-LD offers.availability URL (the
       quantity_and_stock_status field is 0 even for on-sale units, so it is ignored).

The raw family payload is written verbatim to bronze/apple_prices/dt=<dt>/family=<slug>/config.json
and the raw per-SKU payload to .../sku=<sku>.json. One row per SKU per day lands in
lake.bronze.apple_price_raw via MERGE on _hash (sha1(sku|price_idr|availability|observed_date)),
so a same-day rerun appends nothing.

Politeness: browser User-Agent, 0.8-1.5 s sleep between requests, 3 attempts with
exponential backoff, 45 s timeout. This runs once a day, never per-minute.
"""
import argparse
import datetime as dt
import json
import random
import re
import time

import requests

from apple_common import build_config, config_label, map_availability
from common import (BUCKET, as_of, create_table, ensure_schemas, merge_rows, run_id,
                    s3_client, sha1, trino_query, write_json)

BASE = "https://ibox.co.id"
CATEGORY_URL = BASE + "/pages/lihat-semua-mac-757"
FALLBACK_FAMILIES = ["mac-mini-m6", "mac-mini-m5-pro", "mac-studio"]
USER_AGENT = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/120.0 Safari/537.36")
HEADERS = {"User-Agent": USER_AGENT, "Accept-Language": "id-ID,id;q=0.9"}
TIMEOUT = 45
ATTEMPTS = 3

BRONZE_TABLE = "lake.bronze.apple_price_raw"
BRONZE_COLS = [
    ("observed_at", "varchar"),    # ISO-8601 UTC ingest timestamp
    ("dt", "varchar"),             # partition date (YYYY-MM-DD)
    ("family_slug", "varchar"),
    ("sku", "varchar"),
    ("url", "varchar"),
    ("http_status", "integer"),
    ("price_idr", "bigint"),
    ("availability", "varchar"),
    ("product_name", "varchar"),
    ("config_label", "varchar"),
    ("payload_json", "varchar"),   # raw productSimpleResult.data JSON, verbatim
    ("_hash", "varchar"),
    ("_ingested_at", "varchar"),
    ("_run_id", "varchar"),
]

NEXT_DATA_RE = re.compile(r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>', re.S)
JSONLD_RE = re.compile(r'<script[^>]*type="application/ld\+json"[^>]*>(.*?)</script>', re.S)
SLUG_RE = re.compile(r"^mac-(mini|studio)")
SKU_SUFFIX_RE = re.compile(r"-s\d+$")


def get(url):
    """GET with 3 attempts + exponential backoff; last error re-raised."""
    last = None
    for attempt in range(ATTEMPTS):
        try:
            return requests.get(url, headers=HEADERS, timeout=TIMEOUT)
        except requests.RequestException as exc:
            last = exc
            if attempt < ATTEMPTS - 1:
                time.sleep((0.8 * (2 ** attempt)) + random.uniform(0, 0.3))
    raise last


def _backoff(attempt):
    time.sleep(0.8 * (2 ** attempt) + random.uniform(0, 0.3))


def sleep_politely():
    time.sleep(random.uniform(0.8, 1.5))


def extract_next_data(html):
    m = NEXT_DATA_RE.search(html)
    return json.loads(m.group(1)) if m else {}


def _products(node):
    """Yield every Product object in a JSON-LD payload (handles @graph nesting)."""
    if isinstance(node, dict):
        if node.get("@type") == "Product":
            yield node
        for value in node.values():
            yield from _products(value)
    elif isinstance(node, list):
        for item in node:
            yield from _products(item)


def extract_availability(html):
    """Read the JSON-LD Product.offers.availability URL (the Critical note's source)."""
    for m in JSONLD_RE.finditer(html):
        try:
            payload = json.loads(m.group(1))
        except (ValueError, TypeError):
            continue
        for product in _products(payload):
            offers = product.get("offers") or {}
            if isinstance(offers, dict) and offers.get("availability"):
                return map_availability(offers["availability"])
    return "unknown"


def discover_families():
    """Category page -> product slugs matching ^mac-(mini|studio), unioned with the fallback."""
    slugs = set(FALLBACK_FAMILIES)
    try:
        r = get(CATEGORY_URL)
        if r.status_code == 200:
            for m in re.finditer(r"/product/([a-z0-9\-]+)", r.text):
                slug = SKU_SUFFIX_RE.sub("", m.group(1).split("?")[0])
                if SLUG_RE.match(slug):
                    slugs.add(slug)
    except requests.RequestException as exc:
        print("discovery: category fetch failed (%s); using fallback list" % exc)
    return sorted(slugs)


def fetch_family(slug):
    url = "%s/product/%s" % (BASE, slug)
    r = get(url)
    data = extract_next_data(r.text)
    pcr = (data.get("props", {}).get("pageProps", {}) or {}).get("productConfigResult") or {}
    return r.status_code, (pcr.get("data") or {}), r.text


def fetch_family_robust(slug):
    """Fetch the family page, retrying until productConfigResult.data carries variants."""
    status, data, html = None, {}, ""
    for attempt in range(ATTEMPTS):
        try:
            status, data, html = fetch_family(slug)
        except requests.RequestException as exc:
            if attempt == ATTEMPTS - 1:
                raise
            _backoff(attempt)
            continue
        if (data.get("variants") or []):
            return status, data, html
        if attempt < ATTEMPTS - 1:
            _backoff(attempt)
    return status, data, html


def fetch_sku(family_slug, sku):
    url = "%s/product/%s-s%s" % (BASE, family_slug, sku)
    r = get(url)
    html = r.text
    data = extract_next_data(html)
    ppr = (data.get("props", {}).get("pageProps", {}) or {})
    simple = (ppr.get("productSimpleResult") or {}).get("data")
    return r.status_code, url, simple, html, ppr


def fetch_sku_robust(family_slug, sku):
    """Fetch the SKU page, retrying until availability resolves from the JSON-LD."""
    for attempt in range(ATTEMPTS):
        status, url, simple, html, ppr = fetch_sku(family_slug, sku)
        availability = extract_availability(html)
        if availability != "unknown" or attempt == ATTEMPTS - 1:
            return status, url, simple, html, ppr, availability
        _backoff(attempt)
    return status, url, simple, html, ppr, "unknown"


def main():
    ap = argparse.ArgumentParser(description="Ingest iBox Apple desktop SKU prices into bronze.")
    ap.add_argument("--dt", default=as_of(), help="partition date (YYYY-MM-DD)")
    ap.add_argument("--families", default=None,
                    help="comma-separated family slugs (default: discover + fallback)")
    ap.add_argument("--report-out", default=None, help="write a summary JSON here")
    args = ap.parse_args()

    families = ([f.strip() for f in args.families.split(",") if f.strip()]
                if args.families else discover_families())

    s3 = s3_client()
    now = dt.datetime.utcnow().isoformat(timespec="seconds") + "Z"
    rid = run_id()
    rows, failures = [], []
    skus_seen = set()

    for slug in families:
        try:
            status, family_data, _html = fetch_family_robust(slug)
        except requests.RequestException as exc:
            failures.append({"family": slug, "stage": "family", "error": str(exc)})
            continue

        # raw family payload (verbatim productConfigResult.data)
        cfg_key = "bronze/apple_prices/dt=%s/family=%s/config.json" % (args.dt, slug)
        s3.put_object(Bucket=BUCKET, Key=cfg_key,
                      Body=json.dumps(family_data, ensure_ascii=False).encode("utf-8"),
                      ContentType="application/json")

        family_price = family_data.get("price") or family_data.get("min_price")
        variants = family_data.get("variants") or []
        attrs_by_sku = {}
        for v in variants:
            a = {x.get("attribute_label"): x.get("value") for x in (v.get("attribute") or [])}
            attrs_by_sku[str(v.get("sku"))] = a

        for v in variants:
            sku = str(v.get("sku"))
            if not sku:
                continue
            skus_seen.add(sku)
            attrs = attrs_by_sku.get(sku, {})
            try:
                status, url, simple, html, ppr, availability = fetch_sku_robust(slug, sku)
            except requests.RequestException as exc:
                failures.append({"family": slug, "sku": sku, "stage": "sku", "error": str(exc)})
                continue
            sleep_politely()

            price_idr = None
            product_name = None
            if isinstance(simple, dict):
                product_name = simple.get("name")
                price_idr = simple.get("price")
            if price_idr is None:
                price_idr = family_price            # configurable SKU fallback (min price)
            cfg = build_config(product_name, attrs)
            label = config_label(cfg)

            sku_key = "bronze/apple_prices/dt=%s/family=%s/sku=%s.json" % (args.dt, slug, sku)
            raw_payload = json.dumps(simple, ensure_ascii=False) if simple is not None else "null"
            s3.put_object(Bucket=BUCKET, Key=sku_key, Body=raw_payload.encode("utf-8"),
                          ContentType="application/json")

            h = sha1("%s|%s|%s|%s" % (sku, price_idr, availability, args.dt))
            rows.append({
                "observed_at": now, "dt": args.dt, "family_slug": slug, "sku": sku,
                "url": url, "http_status": status, "price_idr": price_idr,
                "availability": availability, "product_name": product_name,
                "config_label": label, "payload_json": raw_payload,
                "_hash": h, "_ingested_at": now, "_run_id": rid,
            })
            if price_idr is None:
                failures.append({"family": slug, "sku": sku, "stage": "price",
                                 "error": "no price from SKU page or family"})

    ensure_schemas()
    create_table(BRONZE_TABLE, BRONZE_COLS)
    existing = {e["_hash"] for e in trino_query('SELECT "_hash" FROM %s' % BRONZE_TABLE)}
    new_rows = [r for r in rows if r["_hash"] not in existing]
    CHUNK = 200
    for i in range(0, len(new_rows), CHUNK):
        merge_rows(BRONZE_TABLE, ["_hash"], new_rows[i:i + CHUNK])

    report = {
        "stage": "ingest",
        "dt": args.dt,
        "families": families,
        "skus_seen": len(skus_seen),
        "rows": len(rows),
        "merged": len(new_rows),
        "failures": failures,
        "run_id": rid,
    }
    if args.report_out:
        write_json(args.report_out, report)
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
