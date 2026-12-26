"""Stage 1 - ingest: Hacker News "Ask HN: Who is hiring?" -> bronze.

Source: the public Algolia HN API (no key, no auth).
  1. GET https://hn.algolia.com/api/v1/search_by_date?query=...&tags=story  -> newest story
     whose title matches "Ask HN: Who is hiring?" (case-insensitive, flexible separators).
  2. GET https://hn.algolia.com/api/v1/items/<objectID> -> the story with its comment tree.
  3. The raw story JSON is saved verbatim to s3://lake/bronze/hn_hiring/dt=<dt>/
     (bronze keeps the payload exactly as the source produced it).
  4. Children are flattened to one row per comment; replies below "top-level" posting
     comments are included but flagged (is_reply), since the posting itself is a top-level
     comment. Rows land in lake.bronze.hn_comments via MERGE on _hash -> reruns are idempotent.

Bronze is immutable append-only: nothing here updates or deletes rows that already exist.
"""
import argparse
import datetime as dt
import json
import sys

import requests

from common import (BUCKET, as_of, clean_text, create_table, ensure_schemas,
                    merge_rows, run_id, s3_client, sha1, sql_str, trino_execute,
                    write_json)

API_BASE = "https://hn.algolia.com/api/v1"
STORY_QUERY = "Ask HN: Who is hiring?"
# Algolia matching is fuzzy; accept the canonical title with optional "?" and minor variation.
STORY_TITLE_RE = r"^\s*Ask\s*HN\s*[:\s]\s*Who\s*(is|are)\s*hiring"

BRONZE_TABLE = "lake.bronze.hn_comments"
BRONZE_COLS = [
    ("id", "varchar"),          # HN comment id
    ("author", "varchar"),
    ("created_at", "varchar"),  # Algolia ISO8601, kept verbatim
    ("text", "varchar"),        # raw comment body (HTML-ish), verbatim
    ("parent_id", "varchar"),
    ("story_id", "varchar"),
    ("story_title", "varchar"),
    ("story_created_at", "varchar"),
    ("is_reply", "boolean"),
    ("_hash", "varchar"),
    ("_ingested_at", "varchar"),
    ("_run_id", "varchar"),
]


def find_newest_story():
    """Newest story whose title matches the who-is-hiring thread."""
    params = {"query": STORY_QUERY, "tags": "story", "hitsPerPage": 50}
    r = requests.get(API_BASE + "/search_by_date", params=params, timeout=30)
    r.raise_for_status()
    hits = r.json().get("hits", [])
    import re
    pat = re.compile(STORY_TITLE_RE, re.I)
    for hit in hits:
        title = hit.get("title") or ""
        if pat.match(title):
            return hit
    raise SystemExit("no story matching %r in the %d most recent hits" % (STORY_QUERY, len(hits)))


def flatten(item, parent_id, story, out):
    """Depth-first flatten of the comment tree."""
    for child in item.get("children", []) or []:
        out.append({
            "id": str(child.get("id")),
            "author": child.get("author"),
            "created_at": child.get("created_at"),
            "text": child.get("text") or "",
            "parent_id": parent_id,
            "story_id": story["id"],
            "story_title": story.get("title"),
            "story_created_at": story.get("created_at"),
            "is_reply": parent_id != story["id"],
        })
        flatten(child, child.get("id"), story, out)


def main():
    ap = argparse.ArgumentParser(description="Ingest the newest Ask HN: Who is hiring? thread.")
    ap.add_argument("--dt", default=as_of(), help="partition date for the raw bronze payload (YYYY-MM-DD)")
    ap.add_argument("--report-out", default=None, help="write a summary JSON here (kestra output file)")
    args = ap.parse_args()

    story = find_newest_story()
    story_id = str(story["objectID"])
    item_r = requests.get(API_BASE + "/items/%s" % story_id, timeout=30)
    item_r.raise_for_status()
    item = item_r.json()

    # bronze raw payload (verbatim source JSON)
    s3 = s3_client()
    raw_key = "bronze/hn_hiring/dt=%s/story_%s.json" % (args.dt, story_id)
    body = json.dumps(item, ensure_ascii=False).encode("utf-8")
    s3.put_object(Bucket=BUCKET, Key=raw_key, Body=body, ContentType="application/json")

    comments = []
    flatten(item, story_id, {"id": story_id, "title": item.get("title"),
                             "created_at": item.get("created_at")}, comments)
    now = dt.datetime.utcnow().isoformat(timespec="seconds") + "Z"
    rid = run_id()
    rows = []
    seen = set()
    for c in comments:
        h = sha1("%s|%s|%s" % (c["id"], c["created_at"], c["text"]))
        if h in seen:                      # identical payload already staged for this run
            continue
        seen.add(h)
        rows.append({
            "id": c["id"], "author": c["author"], "created_at": c["created_at"],
            "text": c["text"], "parent_id": c["parent_id"], "story_id": c["story_id"],
            "story_title": c["story_title"], "story_created_at": c["story_created_at"],
            "is_reply": c["is_reply"], "_hash": h, "_ingested_at": now, "_run_id": rid,
        })

    ensure_schemas()
    create_table(BRONZE_TABLE, BRONZE_COLS)
    # chunked MERGE keeps single SQL statements small enough for Trino
    merged = 0
    CHUNK = 250
    for i in range(0, len(rows), CHUNK):
        merge_rows(BRONZE_TABLE, ["_hash"], rows[i:i + CHUNK])
        merged += len(rows[i:i + CHUNK])

    report = {
        "stage": "ingest",
        "dt": args.dt,
        "source": "%s/search_by_date (algolia hn, public)" % API_BASE,
        "story_id": story_id,
        "story_title": item.get("title"),
        "story_created_at": item.get("created_at"),
        "raw_payload_s3": "s3://%s/%s" % (BUCKET, raw_key),
        "raw_payload_bytes": len(body),
        "comment_rows": len(rows),
        "top_level_postings": sum(1 for r in rows if not r["is_reply"]),
        "merged_rows": merged,
        "bronze_table": BRONZE_TABLE,
        "run_id": rid,
        "ingested_at": now,
    }
    if args.report_out:
        write_json(args.report_out, report)
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
