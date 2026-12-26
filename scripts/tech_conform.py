"""Stage 2 - conform: bronze -> two silver tables.

  lake.silver.tech_downloads_daily   (download_date, ecosystem, tech, downloads)
      a projection of bronze.tech_downloads_raw with the package name mapped back to its
      technology via the TECH dict (each package belongs to exactly one tech).

  lake.silver.tech_mentions_monthly  (month, tech, mentions, total_comments, mention_share)
      word-boundary, case-insensitive regex on the raw comment text (\\bkubernetes\\b,
      \\breact\\b but not reactive). mention_share = mentions / total_comments for that
      hiring month. One row per (month, tech) for every month that has comments, so a
      tech with zero mentions in a month still records share = 0.0 (a real value, not a gap).

Both silver tables are rebuilt wholesale each run (DROP + CREATE + insert), so a rerun is
naturally idempotent and a resumed backfill never leaves stale aggregates.
"""
import argparse
import datetime as dt
import json
from collections import Counter, defaultdict

from common import (create_table, ensure_schemas, run_id, trino_execute,
                    trino_query, write_json)
from tech_common import PATTERNS, TECHS, download_packages, merge_rows_compact

DOWNLOADS_TABLE = "lake.silver.tech_downloads_daily"
DOWNLOADS_COLS = [
    ("download_date", "varchar"),
    ("ecosystem", "varchar"),
    ("tech", "varchar"),
    ("downloads", "bigint"),
]

MENTIONS_TABLE = "lake.silver.tech_mentions_monthly"
MENTIONS_COLS = [
    ("month", "varchar"),          # yyyy-mm
    ("tech", "varchar"),
    ("mentions", "integer"),
    ("total_comments", "integer"),
    ("mention_share", "double"),
]


def _rebuild(table, cols, key_cols, rows):
    trino_execute("DROP TABLE IF EXISTS %s" % table)
    create_table(table, cols)
    CHUNK = 200
    for i in range(0, len(rows), CHUNK):
        merge_rows_compact(table, key_cols, rows[i:i + CHUNK])


def main():
    ap = argparse.ArgumentParser(description="Conform tech downloads + HN mentions into silver.")
    ap.add_argument("--dt", default=None, help="report date (informational)")
    ap.add_argument("--report-out", default=None, help="write a summary JSON here")
    args = ap.parse_args()

    ensure_schemas()
    rid = run_id()

    pkg_to_tech = {(eco, pkg): tech for eco, pkg, tech in download_packages()}

    # --- downloads -----------------------------------------------------------
    dl_rows = []
    for r in trino_query(
            'SELECT "ecosystem", "package", "dt", "downloads" FROM lake.bronze.tech_downloads_raw'):
        tech = pkg_to_tech.get((r["ecosystem"], r["package"]))
        if tech is None:
            continue
        dl_rows.append({
            "download_date": r["dt"], "ecosystem": r["ecosystem"],
            "tech": tech, "downloads": r["downloads"],
        })

    # --- mentions ------------------------------------------------------------
    comments = trino_query('SELECT "thread_month", "text" FROM lake.bronze.hn_hiring_comments')
    total_comments = Counter()
    mentions = defaultdict(Counter)
    for c in comments:
        month = c["thread_month"] or ""
        if not month:
            continue
        text = c["text"] or ""
        total_comments[month] += 1
        for tech in TECHS:
            if PATTERNS[tech].search(text):
                mentions[month][tech] += 1

    mention_rows = []
    for month in sorted(total_comments):
        tc = total_comments[month]
        for tech in TECHS:
            m = mentions[month].get(tech, 0)
            mention_rows.append({
                "month": month, "tech": tech, "mentions": m,
                "total_comments": tc, "mention_share": (m / tc) if tc else 0.0,
            })

    _rebuild(DOWNLOADS_TABLE, DOWNLOADS_COLS, ["download_date", "ecosystem", "tech"], dl_rows)
    _rebuild(MENTIONS_TABLE, MENTIONS_COLS, ["month", "tech"], mention_rows)

    report = {
        "stage": "conform",
        "dt": args.dt,
        "download_rows": len(dl_rows),
        "download_techs": len({r["tech"] for r in dl_rows}),
        "mention_rows": len(mention_rows),
        "mention_months": len(total_comments),
        "mention_techs_nonzero": len({tech for month in mentions
                                     for tech, n in mentions[month].items() if n > 0}),
        "run_id": rid,
    }
    if args.report_out:
        write_json(args.report_out, report)
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
