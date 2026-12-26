"""Parsing-quality report (read-only): salary and location parse coverage on silver,
plus per-pattern hit counts for the conform regexes.

No writes: this script only SELECTs from bronze/silver and prints (or optionally writes a
local JSON report file). It exists so any proposed regex change can be measured against the
current corpus before being adopted - see SPEC-phase2 section 6.

Coverage is reported two ways so a drift between the parser and the stored silver table is
visible:
  * silver columns : counts straight from silver.job_postings (salary_mid / location not null)
  * re-parse       : re-runs scripts/conform.py's regexes over bronze.hn_comments text and
                     counts which pattern produced the value (the first-match precedence the
                     parser uses), plus how many rows each regex matched independently.

  python scripts/parse_eval.py
  python scripts/parse_eval.py --report-out parse_eval.json
"""
import argparse
import json

from common import clean_text, trino_query, write_json

# Reuse the exact parser surface from conform.py so the report describes the shipped logic.
from conform import (
    RE_LOCATION_CITY,
    RE_LOCATION_FIELD,
    RE_RANGE,
    RE_RANGE_K,
    RE_SINGLE_K,
    parse_location,
    parse_salary,
)


def silver_coverage():
    rows = trino_query(
        'SELECT count(*) AS total, '
        '       count(salary_mid) AS salary_parsed, '
        '       count(location) AS location_parsed, '
        '       count(location_bucket) AS location_bucket_present, '
        '       count(company) AS company_parsed, '
        '       count(role_title) AS role_parsed '
        'FROM lake.silver.job_postings')
    return rows[0] if rows else {}


def reparse_hits():
    rows = trino_query('SELECT "id", "text" FROM lake.bronze.hn_comments')
    total = len(rows)
    sal = {"range": 0, "range_k": 0, "single_k": 0, "none": 0}
    sal_any = {"range": 0, "range_k": 0, "single_k": 0}
    loc = {"field": 0, "city": 0, "none": 0}
    loc_any = {"field": 0, "city": 0}
    salary_parsed = location_parsed = 0

    for r in rows:
        text = clean_text(r.get("text") or "")
        first_line = text.split("|")[0] if "|" in text else text[:120]

        # Salary: first-match precedence identical to conform.parse_salary; any_hit counts
        # each regex independently so an overlapping pattern is visible.
        range_hit = RE_RANGE.search(text)
        range_k_hit = RE_RANGE_K.search(text)
        single_k_hit = RE_SINGLE_K.search(text)
        if range_hit:
            sal["range"] += 1
        elif range_k_hit:
            sal["range_k"] += 1
        elif single_k_hit:
            sal["single_k"] += 1
        else:
            sal["none"] += 1
        if range_hit:
            sal_any["range"] += 1
        if range_k_hit:
            sal_any["range_k"] += 1
        if single_k_hit:
            sal_any["single_k"] += 1
        if parse_salary(text)[3] is not None:
            salary_parsed += 1

        # Location: field then city, identical to conform.parse_location on the first line.
        field_hit = RE_LOCATION_FIELD.search(first_line)
        city_hit = RE_LOCATION_CITY.search(first_line)
        if field_hit:
            loc["field"] += 1
        elif city_hit:
            loc["city"] += 1
        else:
            loc["none"] += 1
        if field_hit:
            loc_any["field"] += 1
        if city_hit:
            loc_any["city"] += 1
        if parse_location(first_line):
            location_parsed += 1

    return {
        "bronze_rows": total,
        "salary_pattern_first_match": sal,
        "salary_pattern_any_hit": sal_any,
        "salary_parsed_rows": salary_parsed,
        "location_pattern_first_match": loc,
        "location_pattern_any_hit": loc_any,
        "location_parsed_rows": location_parsed,
    }


def _rate(n, d):
    return round(n / d, 4) if d else 0.0


def main():
    ap = argparse.ArgumentParser(description="Report salary/location parse coverage (read-only).")
    ap.add_argument("--report-out", default=None, help="optional local JSON report path")
    args = ap.parse_args()

    silver = silver_coverage()
    reparse = reparse_hits()
    total = silver.get("total") or 0

    report = {
        "stage": "parse_eval",
        "silver": {
            "rows": total,
            "salary_parsed": silver.get("salary_parsed", 0),
            "salary_coverage": _rate(silver.get("salary_parsed", 0), total),
            "location_parsed": silver.get("location_parsed", 0),
            "location_coverage": _rate(silver.get("location_parsed", 0), total),
            "location_bucket_present": silver.get("location_bucket_present", 0),
            "company_parsed": silver.get("company_parsed", 0),
            "company_coverage": _rate(silver.get("company_parsed", 0), total),
            "role_parsed": silver.get("role_parsed", 0),
            "role_coverage": _rate(silver.get("role_parsed", 0), total),
        },
        "reparse": {
            "bronze_rows": reparse["bronze_rows"],
            "salary_parsed": reparse["salary_parsed_rows"],
            "salary_coverage": _rate(reparse["salary_parsed_rows"], reparse["bronze_rows"]),
            "location_parsed": reparse["location_parsed_rows"],
            "location_coverage": _rate(reparse["location_parsed_rows"], reparse["bronze_rows"]),
            "salary_pattern_first_match": reparse["salary_pattern_first_match"],
            "salary_pattern_any_hit": reparse["salary_pattern_any_hit"],
            "location_pattern_first_match": reparse["location_pattern_first_match"],
            "location_pattern_any_hit": reparse["location_pattern_any_hit"],
        },
    }
    # Consistency check: silver rows with a salary_mid should equal the re-parsed count.
    report["reparse_matches_silver"] = (
        reparse["salary_parsed_rows"] == silver.get("salary_parsed", -1)
        and reparse["location_parsed_rows"] == silver.get("location_parsed", -1))

    if args.report_out:
        write_json(args.report_out, report)
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
