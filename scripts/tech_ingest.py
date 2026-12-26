"""Stage 1 - ingest: package downloads (PyPI + npm) and HN hiring-thread comments -> bronze.

Two bronze tables (both idempotent MERGE on `_hash`, so a rerun appends nothing):

  lake.bronze.tech_downloads_raw   one row per (ecosystem, package, day)
  lake.bronze.hn_hiring_comments   one row per HN comment (append-only)

Downloads:
  * pypi  https://pypistats.org/api/packages/<pkg>/overall?mirrors=false  -> data[] {date, downloads}
  * npm   https://api.npmjs.org/downloads/range/<start>:<end>/<pkg>       -> downloads[] {day, downloads}

HN: the verified Algolia story search (tags=story, hitsPerPage=100) is paginated to the full
thread list, then each thread's comments (tags=comment,story_<id>, hitsPerPage=1000) are
paginated and written verbatim. The backfill is resumable: threads already present in bronze
(distinct thread_id) are skipped.

Politeness: 1.0 s between package calls, 0.5 s between HN calls, 3 attempts with exponential
backoff. A failed fetch is recorded as a failure — never fabricated as zero.
"""
import argparse
import datetime as dt
import json
import random
import time
import urllib.parse

import requests

from common import (as_of, create_table, ensure_schemas, run_id, sha1,
                    trino_query, write_json)
from tech_common import download_packages, merge_rows_compact, TECHS

PYPI_URL = "https://pypistats.org/api/packages/{pkg}/overall?mirrors=false"
NPM_URL = "https://api.npmjs.org/downloads/range/{start}:{end}/{pkg}"
HN_SEARCH_URL = "https://hn.algolia.com/api/v1/search"

HN_STORY_QUERY = '"Ask HN: Who is hiring?"'
HN_STORY_NUMERIC = "created_at_i>1420070400"   # 2015-01-01 (spec section 2.C)
TIMEOUT = 45
ATTEMPTS = 3

DOWNLOADS_TABLE = "lake.bronze.tech_downloads_raw"
DOWNLOADS_COLS = [
    ("observed_at", "varchar"),    # ISO-8601 UTC ingest timestamp
    ("dt", "varchar"),             # download day (yyyy-mm-dd) — the row grain
    ("ecosystem", "varchar"),      # pypi | npm
    ("package", "varchar"),
    ("downloads", "bigint"),
    ("url", "varchar"),
    ("payload_json", "varchar"),   # the raw {date, downloads} / {day, downloads} point
    ("_hash", "varchar"),
    ("_ingested_at", "varchar"),
    ("_run_id", "varchar"),
]

COMMENTS_TABLE = "lake.bronze.hn_hiring_comments"
COMMENTS_COLS = [
    ("thread_id", "varchar"),
    ("thread_month", "varchar"),   # yyyy-mm of the hiring thread
    ("comment_id", "varchar"),
    ("author", "varchar"),
    ("created_at", "varchar"),
    ("text", "varchar"),           # raw comment_text, HTML kept verbatim
    ("_hash", "varchar"),
    ("_ingested_at", "varchar"),
    ("_run_id", "varchar"),
]


def get_json(url, params=None):
    """GET a JSON document with 3 attempts + exponential backoff; last error re-raised."""
    last = None
    for attempt in range(ATTEMPTS):
        try:
            r = requests.get(url, params=params, timeout=TIMEOUT)
            if r.status_code == 200:
                return r.json()
            last = RuntimeError("HTTP %s for %s" % (r.status_code, url))
        except requests.RequestException as exc:
            last = exc
        if attempt < ATTEMPTS - 1:
            time.sleep(0.8 * (2 ** attempt) + random.uniform(0, 0.3))
    raise last


def months_ago(iso_date, months):
    y, m, d = (int(x) for x in iso_date.split("-"))
    m -= months
    while m < 1:
        m += 12
        y -= 1
    return "%04d-%02d-%02d" % (y, m, d)


def fetch_pypi(pkg):
    url = PYPI_URL.format(pkg=urllib.parse.quote(pkg, safe=""))
    data = get_json(url)
    return [(p["date"], p["downloads"]) for p in data.get("data", [])
            if p.get("category") == "without_mirrors"]


def fetch_npm(pkg, start, end):
    url = NPM_URL.format(start=start, end=end, pkg=urllib.parse.quote(pkg, safe="@"))
    data = get_json(url)
    return [(p["day"], p["downloads"]) for p in data.get("downloads", [])]


def ingest_downloads(end_date, backfill_months, now, rid):
    """Return (rows, failures) for every configured package."""
    start = months_ago(end_date, backfill_months)
    rows, failures = [], []
    for eco, pkg, tech in download_packages():
        try:
            if eco == "pypi":
                points = fetch_pypi(pkg)
            else:
                points = fetch_npm(pkg, start, end_date)
        except Exception as exc:
            failures.append({"ecosystem": eco, "package": pkg, "tech": tech, "error": str(exc)})
            time.sleep(1.0)
            continue
        url = (PYPI_URL.format(pkg=urllib.parse.quote(pkg, safe=""))
               if eco == "pypi"
               else NPM_URL.format(start=start, end=end_date, pkg=urllib.parse.quote(pkg, safe="@")))
        kept = 0
        for day, downloads in points:
            if day < start:                      # outside the backfill window
                continue
            kept += 1
            point = {"date": day, "downloads": downloads} if eco == "pypi" \
                else {"day": day, "downloads": downloads}
            rows.append({
                "observed_at": now, "dt": day, "ecosystem": eco, "package": pkg,
                "downloads": downloads, "url": url,
                "payload_json": json.dumps(point),
                "_hash": sha1("%s|%s|%s" % (eco, pkg, day)),
                "_ingested_at": now, "_run_id": rid,
            })
        print("downloads %-6s %-22s -> %d points (kept %d)" % (eco, pkg, len(points), kept))
        time.sleep(1.0)
    return rows, failures


def fetch_stories():
    """Paginate the verified story search to the full thread list."""
    stories, page = [], 0
    while True:
        params = {"query": HN_STORY_QUERY, "tags": "story", "hitsPerPage": 100,
                  "numericFilters": HN_STORY_NUMERIC, "page": page}
        data = get_json(HN_SEARCH_URL, params)
        hits = data.get("hits", [])
        stories.extend(hits)
        if not hits or (page + 1) >= data.get("nbPages", 0):
            break
        page += 1
        time.sleep(0.5)
    return stories


def fetch_comments(thread_id):
    """Paginate every comment for one story (tags=comment,story_<id>)."""
    comments, page = [], 0
    while True:
        params = {"tags": "comment,story_%s" % thread_id, "hitsPerPage": 1000, "page": page}
        data = get_json(HN_SEARCH_URL, params)
        hits = data.get("hits", [])
        comments.extend(hits)
        if not hits or (page + 1) >= data.get("nbPages", 0):
            break
        page += 1
        time.sleep(0.5)
    return comments


def ingest_hiring(now, rid):
    """Return (rows, failures, threads_seen, threads_skipped)."""
    existing = {r["thread_id"] for r in
                trino_query('SELECT DISTINCT "thread_id" FROM %s' % COMMENTS_TABLE)}
    stories = fetch_stories()
    rows, failures = [], []
    skipped = 0
    for s in stories:
        tid = s.get("objectID")
        if not tid:
            continue
        if tid in existing:
            skipped += 1
            continue
        created = s.get("created_at") or ""
        thread_month = created[:7] if len(created) >= 7 else ""
        try:
            comments = fetch_comments(tid)
        except Exception as exc:
            failures.append({"thread_id": tid, "stage": "comments", "error": str(exc)})
            time.sleep(0.5)
            continue
        for c in comments:
            cid = c.get("objectID")
            if cid is None:
                continue
            rows.append({
                "thread_id": tid, "thread_month": thread_month, "comment_id": str(cid),
                "author": c.get("author"), "created_at": c.get("created_at"),
                "text": c.get("comment_text") or c.get("text") or "",
                "_hash": sha1(str(cid)),
                "_ingested_at": now, "_run_id": rid,
            })
        print("thread %-9s %-7s -> %d comments" % (tid, thread_month, len(comments)))
        time.sleep(0.5)
    return rows, failures, len(stories), skipped


def main():
    ap = argparse.ArgumentParser(description="Ingest tech downloads + HN hiring comments.")
    ap.add_argument("--dt", default=as_of(), help="end date for the downloads backfill (YYYY-MM-DD)")
    ap.add_argument("--backfill-months", type=int, default=36,
                    help="downloads backfill window in months (HN always full history)")
    ap.add_argument("--report-out", default=None, help="write a summary JSON here")
    args = ap.parse_args()

    now = dt.datetime.utcnow().isoformat(timespec="seconds") + "Z"
    rid = run_id()

    ensure_schemas()
    create_table(DOWNLOADS_TABLE, DOWNLOADS_COLS)
    create_table(COMMENTS_TABLE, COMMENTS_COLS)

    dl_rows, dl_failures = ingest_downloads(args.dt, args.backfill_months, now, rid)
    existing_dl = {r["_hash"] for r in trino_query('SELECT "_hash" FROM %s' % DOWNLOADS_TABLE)}
    new_dl = [r for r in dl_rows if r["_hash"] not in existing_dl]
    CHUNK = 200
    for i in range(0, len(new_dl), CHUNK):
        merge_rows_compact(DOWNLOADS_TABLE, ["_hash"], new_dl[i:i + CHUNK])

    comment_rows, hn_failures, threads_seen, threads_skipped = ingest_hiring(now, rid)
    existing_c = {r["_hash"] for r in trino_query('SELECT "_hash" FROM %s' % COMMENTS_TABLE)}
    new_c = [r for r in comment_rows if r["_hash"] not in existing_c]
    for i in range(0, len(new_c), CHUNK):
        merge_rows_compact(COMMENTS_TABLE, ["_hash"], new_c[i:i + CHUNK])

    report = {
        "stage": "ingest",
        "dt": args.dt,
        "backfill_months": args.backfill_months,
        "technologies": len(TECHS),
        "download_rows": len(dl_rows),
        "download_merged": len(new_dl),
        "download_failures": dl_failures,
        "hn_threads": threads_seen,
        "hn_threads_skipped": threads_skipped,
        "hn_comment_rows": len(comment_rows),
        "hn_comment_merged": len(new_c),
        "hn_failures": hn_failures,
        "run_id": rid,
    }
    if args.report_out:
        write_json(args.report_out, report)
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
