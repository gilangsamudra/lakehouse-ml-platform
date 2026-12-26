"""Stage 1 - ingest: PIHPS daily staple-food prices + Open-Meteo weather -> bronze.

Two bronze tables, both idempotent MERGE on `_hash` (a rerun appends nothing):

  lake.bronze.food_prices_raw   one row per (commodity, day)
  lake.bronze.weather_raw       one row per (region, day)

Prices (PIHPS / Bank Indonesia), working headless flow with no key:
  1. GET https://www.bi.go.id/hargapangan with a browser User-Agent and a cookie jar;
     capture the hidden `<input id="temp_id" ... value="<uuid>">` GUID and keep the
     session cookies (WSAntiforgeryCookie, TS01...).
  2. For each commodity: GET .../Home/GetChartData?tempId=<guid>&comName=<name>&_=<rand>
     -> {"data":[{"date":"2026-12-01T00:00:00","name":...,"denomination":"kg",
        "price_type_id":1,"nominal":39200.0,...}]}.
  HARD LIMIT: the endpoint returns ONLY a rolling window of the latest ~6-8 trading days
  (startDate/endDate/periode are ignored).
  History therefore accumulates forward, one day at a time;
  nothing here backfills or interpolates a price history.

Weather (Open-Meteo), free, no key:
  archive  https://archive-api.open-meteo.com/v1/archive?latitude=..&longitude=..&
           start_date=..&end_date=..&daily=precipitation_sum,temperature_2m_max,
           temperature_2m_min&timezone=Asia%2FJakarta            (1940 -> yesterday+)
  forecast https://api.open-meteo.com/v1/forecast?...&daily=precipitation_sum
           (today + 7, forward fill)

  Daily run: one archive call per region (recent ~45 days) + one forecast call per region.
  --weather-backfill: the one-off 3-year history, paginated by month (36 archive calls per
  region). The 3-year window feeds the dbt `precip_anomaly_pct` trailing baseline; after the
  backfill the daily run only appends new days.

Politeness: 1.0 s between PIHPS commodity calls, 0.5 s between Open-Meteo calls, 3 attempts
with exponential backoff. A failed fetch is recorded as a failure - never fabricated as zero.
"""
import argparse
import datetime as dt
import json
import random
import re
import time

import requests

from common import (as_of, create_table, ensure_schemas, run_id, sha1,
                    trino_query, write_json)
from food_common import COMMODITIES, REGIONS, merge_rows_compact

PIHPS_PAGE = "https://www.bi.go.id/hargapangan"
PIHPS_CHART = "https://www.bi.go.id/hargapangan/WebSite/Home/GetChartData"
ARCHIVE_URL = ("https://archive-api.open-meteo.com/v1/archive"
               "?latitude={lat}&longitude={lon}&start_date={start}&end_date={end}"
               "&daily=precipitation_sum,temperature_2m_max,temperature_2m_min"
               "&timezone=Asia%2FJakarta")
FORECAST_URL = ("https://api.open-meteo.com/v1/forecast"
                "?latitude={lat}&longitude={lon}"
                "&daily=precipitation_sum,temperature_2m_max,temperature_2m_min"
                "&timezone=Asia%2FJakarta&forecast_days=7")

USER_AGENT = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/120.0 Safari/537.36")
HEADERS = {"User-Agent": USER_AGENT, "Accept-Language": "id-ID,id;q=0.9"}
TIMEOUT = 45
ATTEMPTS = 3
BACKFILL_YEARS = 3

PRICES_TABLE = "lake.bronze.food_prices_raw"
PRICES_COLS = [
    ("observed_at", "varchar"),     # ISO-8601 UTC ingest timestamp
    ("dt", "varchar"),              # price day (yyyy-mm-dd) - the row grain
    ("commodity", "varchar"),
    ("denomination", "varchar"),    # kg / liter / butir (as reported by PIHPS)
    ("price_nominal", "double"),    # reported price in IDR per reported unit
    ("source", "varchar"),
    ("payload_json", "varchar"),    # raw GetChartData point, verbatim
    ("_hash", "varchar"),
]

WEATHER_TABLE = "lake.bronze.weather_raw"
WEATHER_COLS = [
    ("observed_at", "varchar"),
    ("dt", "varchar"),              # weather day (yyyy-mm-dd)
    ("region", "varchar"),
    ("lat", "double"),
    ("lon", "double"),
    ("precip_mm", "double"),
    ("tmax_c", "double"),
    ("tmin_c", "double"),
    ("source", "varchar"),
    ("payload_json", "varchar"),    # raw archive/forecast daily point, verbatim
    ("_hash", "varchar"),
]

TEMP_ID_RE = re.compile(r'<input[^>]*id="temp_id"[^>]*value="([^"]+)"')


def get_json(session, url, params=None):
    """GET a JSON document with 3 attempts + exponential backoff; last error re-raised."""
    last = None
    for attempt in range(ATTEMPTS):
        try:
            r = session.get(url, params=params, headers=HEADERS, timeout=TIMEOUT)
            if r.status_code == 200:
                return r
            last = RuntimeError("HTTP %s for %s" % (r.status_code, url))
        except requests.RequestException as exc:
            last = exc
        if attempt < ATTEMPTS - 1:
            time.sleep(0.8 * (2 ** attempt) + random.uniform(0, 0.3))
    raise last


def pihps_session():
    """Establish the PIHPS session and return (session, temp_id)."""
    s = requests.Session()
    s.headers.update(HEADERS)
    r = s.get(PIHPS_PAGE, timeout=TIMEOUT)
    m = TEMP_ID_RE.search(r.text)
    if not m:
        raise RuntimeError("temp_id not found on hargapangan page (layout change?)")
    return s, m.group(1)


def fetch_pihps_prices(now, rid):
    """Return (rows, failures) for every configured commodity (MTD only)."""
    s, temp_id = pihps_session()
    rows, failures = [], []
    for name in COMMODITIES:
        params = {"tempId": temp_id,
                  "comName": name,
                  "_": str(random.randint(1000, 99999999))}
        try:
            r = get_json(s, PIHPS_CHART, params=params)
            payload = r.json()
            points = payload.get("data") or []
        except Exception as exc:
            failures.append({"commodity": name, "stage": "price", "error": str(exc)})
            time.sleep(1.0)
            continue
        kept = 0
        for p in points:
            date = (p.get("date") or "")[:10]
            if not date:
                continue
            nominal = p.get("nominal")
            # the echoed `name` is trimmed ("Cabai Merah Keriting"), the query name may not
            # be; strip so the bronze `commodity` label and _hash are stable across both.
            commodity = (p.get("name") or name).strip()
            kept += 1
            rows.append({
                "observed_at": now, "dt": date, "commodity": commodity,
                "denomination": p.get("denomination"),
                "price_nominal": float(nominal) if nominal is not None else None,
                "source": "pihps",
                "payload_json": json.dumps(p, ensure_ascii=False),
                "_hash": sha1("%s|%s" % (commodity, date)),
            })
        print("price  %-28s -> %d points (MTD)" % (name, len(points)))
        time.sleep(1.0)
    return rows, failures


def add_months(iso_date, months):
    """Shift iso_date (yyyy-mm-dd) by `months`, clamping the day to the target month."""
    import calendar
    y, m, d = (int(x) for x in iso_date.split("-"))
    idx = (y * 12 + (m - 1)) + months
    ny, nm = divmod(idx, 12)
    nm += 1
    nd = min(d, calendar.monthrange(ny, nm)[1])
    return "%04d-%02d-%02d" % (ny, nm, nd)


def month_windows(start_date, end_date):
    """Yield (start, end) month-bounded windows covering [start_date, end_date]."""
    import calendar
    y, m = int(start_date[:4]), int(start_date[5:7])
    while "%04d-%02d" % (y, m) <= end_date[:7]:
        last = calendar.monthrange(y, m)[1]
        month_end = "%04d-%02d-%02d" % (y, m, last)
        yield max(start_date, "%04d-%02d-01" % (y, m)), min(end_date, month_end)
        m += 1
        if m > 12:
            m = 1
            y += 1


def _weather_point(region, day, p):
    """Build a bronze weather row for one day of an archive/forecast response."""
    if day is None or day == "":
        return None
    precip = p.get("precipitation_sum")
    tmax = p.get("temperature_2m_max")
    tmin = p.get("temperature_2m_min")
    return {
        "observed_at": None,  # filled by caller
        "dt": day,
        "region": region["region"],
        "lat": region["lat"],
        "lon": region["lon"],
        "precip_mm": float(precip) if precip is not None else None,
        "tmax_c": float(tmax) if tmax is not None else None,
        "tmin_c": float(tmin) if tmin is not None else None,
        "source": None,        # filled by caller
        "payload_json": None,  # filled by caller
        "_hash": sha1("%s|%s" % (region["region"], day)),
    }


def _parse_daily(r):
    """Split an Open-Meteo JSON body into a list of {day, precip, tmax, tmin} dicts."""
    daily = r.json().get("daily") or {}
    times = daily.get("time") or []
    precip = daily.get("precipitation_sum") or []
    tmax = daily.get("temperature_2m_max") or []
    tmin = daily.get("temperature_2m_min") or []
    return [{"day": times[i], "precipitation_sum": precip[i] if i < len(precip) else None,
             "temperature_2m_max": tmax[i] if i < len(tmax) else None,
             "temperature_2m_min": tmin[i] if i < len(tmin) else None}
            for i in range(len(times))]


def fetch_weather(now, backfill=False):
    """Return (rows, failures, total_points).

    backfill=False: daily run - one archive call (recent ~45 days) + one forecast call
                    (today + 7 forward fill) per region.
    backfill=True : one-off 3-year history, paginated by month per region.
    """
    s = requests.Session()
    s.headers.update(HEADERS)
    rows, failures = [], []
    total = 0

    for region in REGIONS:
        if backfill:
            end = as_of()
            start = add_months(end, -BACKFILL_YEARS * 12)
            for ws, we in month_windows(start, end):
                url = ARCHIVE_URL.format(lat=region["lat"], lon=region["lon"],
                                         start=ws, end=we)
                try:
                    r = get_json(s, url)
                    pts = _parse_daily(r)
                except Exception as exc:
                    failures.append({"region": region["region"], "stage": "archive",
                                     "window": "%s..%s" % (ws, we), "error": str(exc)})
                    time.sleep(0.5)
                    continue
                for p in pts:
                    row = _weather_point(region, p["day"], p)
                    if row is None:
                        continue
                    row["observed_at"] = now
                    row["source"] = "open-meteo"
                    row["payload_json"] = json.dumps(p)
                    rows.append(row)
                    total += 1
                time.sleep(0.5)
        else:
            # one archive call for the recent window (keeps rolling windows + baseline fresh)
            end = as_of()
            start = (dt.date.fromisoformat(end) - dt.timedelta(days=45)).isoformat()
            url = ARCHIVE_URL.format(lat=region["lat"], lon=region["lon"],
                                     start=start, end=end)
            try:
                r = get_json(s, url)
                pts = _parse_daily(r)
            except Exception as exc:
                failures.append({"region": region["region"], "stage": "archive",
                                 "window": "%s..%s" % (start, end), "error": str(exc)})
                pts = []
            for p in pts:
                row = _weather_point(region, p["day"], p)
                if row is None:
                    continue
                row["observed_at"] = now
                row["source"] = "open-meteo"
                row["payload_json"] = json.dumps(p)
                rows.append(row)
                total += 1
            time.sleep(0.5)

            # forecast today + 7 (forward fill for the days archive hasn't covered yet)
            try:
                r = get_json(s, FORECAST_URL.format(lat=region["lat"], lon=region["lon"]))
                fpts = _parse_daily(r)
            except Exception as exc:
                failures.append({"region": region["region"], "stage": "forecast",
                                 "error": str(exc)})
                fpts = []
            for p in fpts:
                row = _weather_point(region, p["day"], p)
                if row is None:
                    continue
                row["observed_at"] = now
                row["source"] = "open-meteo-forecast"
                row["payload_json"] = json.dumps(p)
                rows.append(row)
                total += 1
            time.sleep(0.5)

    # de-dup within the run: archive (observed) wins over forecast for the same (region, day)
    dedup = {}
    for r in rows:
        dedup.setdefault(r["_hash"], r)
    return list(dedup.values()), failures, total


def merge_into(table, cols, key_cols, rows):
    existing = {e["_hash"] for e in trino_query('SELECT "_hash" FROM %s' % table)}
    new_rows = [r for r in rows if r["_hash"] not in existing]
    CHUNK = 200
    for i in range(0, len(new_rows), CHUNK):
        merge_rows_compact(table, key_cols, new_rows[i:i + CHUNK])
    return len(rows), len(new_rows)


def main():
    ap = argparse.ArgumentParser(description="Ingest PIHPS food prices + Open-Meteo weather.")
    ap.add_argument("--dt", default=as_of(), help="report date (YYYY-MM-DD)")
    ap.add_argument("--weather-backfill", action="store_true",
                    help="one-off 3-year weather backfill, paginated by month (default: daily)")
    ap.add_argument("--report-out", default=None, help="write a summary JSON here")
    args = ap.parse_args()

    now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    rid = run_id()

    ensure_schemas()
    create_table(PRICES_TABLE, PRICES_COLS)
    create_table(WEATHER_TABLE, WEATHER_COLS)

    # --- prices (always MTD) -------------------------------------------------
    price_rows, price_failures = fetch_pihps_prices(now, rid)
    price_total, price_merged = merge_into(PRICES_TABLE, PRICES_COLS, ["_hash"], price_rows)

    # --- weather -------------------------------------------------------------
    weather_rows, weather_failures, weather_points = fetch_weather(now, args.weather_backfill)
    weather_total, weather_merged = merge_into(WEATHER_TABLE, WEATHER_COLS, ["_hash"], weather_rows)

    report = {
        "stage": "ingest",
        "dt": args.dt,
        "weather_backfill": args.weather_backfill,
        "commodities": len(COMMODITIES),
        "price_rows": price_total,
        "price_merged": price_merged,
        "price_failures": price_failures,
        "regions": len(REGIONS),
        "weather_points": weather_points,
        "weather_rows": weather_total,
        "weather_merged": weather_merged,
        "weather_failures": weather_failures,
        "run_id": rid,
    }
    if args.report_out:
        write_json(args.report_out, report)
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
