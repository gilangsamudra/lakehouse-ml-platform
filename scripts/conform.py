"""Stage 2 - conform: bronze.hn_comments -> silver.job_postings.

HN hiring posts follow the loose convention "Company: X | Location: Y | Remote: yes | $140k-180k".
Everything here is documented regex parsing over the cleaned comment text - no NLP API, no
lookup table. Parse coverage (how many rows could actually be parsed) is reported at the end
and surfaced as a Kestra flow output; unparsed fields are kept as NULL in silver.

Cleaning:   html entities + tags stripped (clean_text in common.py), whitespace collapsed.
A post is split once into |-separated segments. 189 of 292 bronze rows are pipe-formatted
"Company | Role | Location | ...", so the parsers work on the segment list rather than on a
pre-truncated first segment (the old code split the first segment again, so every pipe
fallback was dead).

Company      (?:^|\\|)\\s*(?:company|org|employer)\\s*[:\\-–]\\s*([^|;]{2,80})  in segments 0-2
             else: the head segment, after stripping bracket/emoji/URL noise, when it is not a
             remote marker, employment type, URL, location or obvious sentence (<= 12 words)
Role         (?:^|\\||;)\\s*(?:role|position|title|job)\\s*[:\\-–]\\s*([^|;]{2,80})
             else: segment 1 or 2 when it is 2-80 chars, <= 10 words, no digits, and is not a
             remote/employment/location line
Location     (?:^|\\||;)\\s*(?:loc(?:ation)?|city|based in)\\s*[:\\-–]\\s*([^|;]{2,80})
             else: the first segment led by a remote marker, or containing a "City, Country"
             style match (2-letter state/country code or a country name)
Remote       \\b(remote|anywhere|work from anywhere|fully distributed|worldwide)\\b  (case-insensitive)
             minus the negations on[- ]?site / "no remote" / "not remote".
Salary text  kept verbatim in salary_text when a money pattern matched.
Salary numbers - annual midpoint only when the whole range parses:
  RANGE   \\$?\\s*(\\d{1,3}(?:,\\d{3})*|\\d+)\\s*([-–—~]{1,2}|\\bto\\b)\\s*(\\d{1,3}(?:,\\d{3})*|\\d+)\\s*k?\\b
  RANGE-K (\\d+)\\s*[-–—~]{1,2}\\s*(\\d+)\\s*k\\b                       (bare "140-180k")
  SINGLE-K \\$(\\d{1,3}(?:,\\d{3})*|\\d+)\\s*k\\b                      (a single disclosed number)
  Unit heuristic (conservative, documented):
    * explicit k/K inside the matched span            -> x1000
    * else if a salary context word is present (salary/comp/compensation/pay/ctc/annual/yr)
      and the upper endpoint <= 350                    -> x1000   (raw "350" is implausible)
    * else if upper endpoint in [1000, 400000]          -> as-is   (already in absolute units)
    * else not parseable                                -> NULL numbers, salary_text kept
  Guards: both endpoints must end up inside [5k, 500k] and the span >= 5k. This rejects
  hourly ranges ("30-50") and date-like matches. Only ranges produce a midpoint.
"""
import argparse
import datetime as dt
import json
import re

from common import (as_of, clean_text, create_table, ensure_schemas, merge_rows,
                    norm_company, pct, run_id, role_bucket, trino_execute, trino_query,
                    write_json)

SILVER_TABLE = "lake.silver.job_postings"

RE_COMPANY_FIELD = re.compile(r"(?:^|\|)\s*(?:company|org(?:anization)?|employer)\s*[:\-–]\s*([^|;]{2,80})", re.I)
RE_ROLE_FIELD = re.compile(r"(?:^|\||;)\s*(?:role|position|title|job)\s*[:\-–]\s*([^|;]{2,80})", re.I)
RE_LOCATION_FIELD = re.compile(r"(?:^|\||;)\s*(?:loc(?:ation)?|city|based in)\s*[:\-–]\s*([^|;]{2,80})", re.I)
RE_REMOTE = re.compile(r"\b(remote|anywhere|work from anywhere|fully distributed|worldwide|remote[- ]friendly)\b", re.I)
RE_NOT_REMOTE = re.compile(r"\b(on[- ]?site|no remote|not remote)\b", re.I)
RE_URL = re.compile(r"\b(?:https?://\S+|www\.\S+)$", re.I)
RE_EMOJI_NOISE = re.compile(r"^[\W_]+")
RE_JOB_SQUARE = re.compile(r"^\[[^\]]{1,30}\]\s*")

# Segment classifiers. "remote" is both a work arrangement and - per the spec - an
# employment-type token, so the role parser rejects either classification.
RE_EMPLOYMENT = re.compile(
    r"\b(full[ -]?time|part[ -]?time|contract|contractor|intern(?:ship)?s?|freelance|"
    r"temporary|temp|remote)\b", re.I)
RE_ARRANGEMENT = re.compile(
    r"\b(onsite|on[ -]?site|hybrid|in[ -]?office|remote|worldwide|anywhere|distributed)\b", re.I)
RE_URL_ANY = re.compile(r"https?://|www\.", re.I)

# US state / common country codes only. A bare [A-Z]{2} also matches role-list noise such
# as "Kubernetes, Security" or "NVIDIA, GV"; the closed set keeps "City, ST/CC" honest.
REGION_CODES = (
    "AL AK AZ AR CA CO CT DE FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV "
    "NH NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY DC "
    "UK US USA UAE CH DE FR ES PT NL BE SE NO DK FI IE IT AT PL CZ EE LV LT RO BG GR TR IL "
    "IN SG JP KR CN TW HK AU NZ CA MX BR AR CL ZA AE SA QA UA RS HR SI SK HU IS LU MT CY"
).split()
REGION_NAMES = (
    "United States|United Kingdom|United Arab Emirates|Saudi Arabia|South Korea|"
    "South Africa|New Zealand|Czech Republic|The Netherlands|Hong Kong|Sri Lanka|"
    "Canada|Mexico|Brazil|Argentina|Chile|Colombia|Peru|Uruguay|Germany|France|Spain|"
    "Portugal|Ireland|Scotland|England|Wales|Sweden|Norway|Denmark|Finland|Iceland|"
    "Poland|Czechia|Slovakia|Hungary|Romania|Bulgaria|Greece|Turkey|Türkiye|Austria|"
    "Switzerland|Belgium|Luxembourg|Italy|Malta|Cyprus|Estonia|Latvia|Lithuania|Ukraine|"
    "Serbia|Croatia|Slovenia|Bosnia|Albania|Moldova|Georgia|Armenia|Israel|Egypt|Morocco|"
    "Nigeria|Kenya|Ghana|Qatar|Kuwait|Bahrain|Oman|Jordan|Lebanon|Pakistan|India|"
    "Bangladesh|Nepal|China|Japan|Korea|Taiwan|Singapore|Malaysia|Indonesia|Philippines|"
    "Vietnam|Thailand|Australia|Netherlands"
)
RE_LOCATION_CITY = re.compile(
    r"(?:^|\||;|\b)\s*([A-Z][A-Za-z .'-]{1,30},\s*(?:%s|%s)\b)"
    % ("|".join(REGION_CODES), REGION_NAMES))
REGION_CODE_SET = {c.upper() for c in REGION_CODES}
REGION_NAME_SET = {n.lower() for n in REGION_NAMES.split("|")}

# A company name does not end in ?/!, run two sentences together, open with a greeting or
# pronoun, or start with a bare count ("4 genuine applications now ...").
RE_SENTENCE = re.compile(r"[?!]|\.\s|\.$")
RE_NONCOMPANY_START = re.compile(
    r"^(?:hi|hey|hello|hiya|thanks|thank|please|also|just|nothing|hahaha+|i|i'm|ive|i've|"
    r"we're|our|my|what|why|how|when|where|who|is|are|do|does|did|can|could|would|should|"
    r"the|a|an|this|that|these|those|there|it|its|you|your|if|so|but|and|or|for|with|"
    r"without|any|anyone|everyone|somebody|someone|still|again|maybe|not|no|yes|ok|okay|"
    r"sure|seeking|don't|do not)\b", re.I)
RE_DIGIT_START = re.compile(r"^\d+\s")

RE_RANGE = re.compile(
    r"\$?\s*(\d{1,3}(?:,\d{3})*|\d+)\s*(?:[-–—~]{1,2}|\bto\b)\s*(?:(\$|USD|EUR|GBP|€|£)\s*)?"
    r"(\d{1,3}(?:,\d{3})*|\d+)\s*k?\b(?:,|\.|;|$|\s)", re.I)
RE_RANGE_K = re.compile(r"(\d{1,4})\s*(?:[-–—~]{1,2}|\bto\b)\s*(\d{1,4})\s*k\b", re.I)
RE_SINGLE_K = re.compile(r"\$(\d{1,3}(?:,\d{3})*|\d+)\s*k\b", re.I)
RE_MONEY_CONTEXT = re.compile(r"\b(salary|compensation|comp\b|total comp|pay\b|ctc|annual|yearly|per year|/yr)\b", re.I)
RE_CURRENCY = re.compile(r"(\$|USD|EUR|GBP|€|£|CHF|SEK|NOK|CAD|AUD)")
CURRENCY_MAP = {"$": "USD", "USD": "USD", "EUR": "EUR", "€": "EUR", "GBP": "GBP", "£": "GBP",
                "CHF": "CHF", "SEK": "SEK", "NOK": "NOK", "CAD": "CAD", "AUD": "AUD"}


def _num(s):
    return float(s.replace(",", ""))


def _segments(value):
    """Accept either the prebuilt segment list (main) or a pipe string (unit tests)."""
    if isinstance(value, str):
        return [s.strip() for s in value.split("|")]
    return [s.strip() for s in value]


def _tidy_company(seg):
    seg = RE_JOB_SQUARE.sub("", seg or "")
    seg = RE_EMOJI_NOISE.sub("", seg or "")
    seg = (seg or "").strip()
    seg = RE_URL.sub("", seg).strip()
    seg = re.sub(r"\s{2,}", " ", seg).strip(" -|,.:/")
    if not seg or len(seg) > 80 or seg.lower() in {"hiring", "who is hiring", "we are hiring"}:
        return None
    return seg


def _is_region_exact(seg):
    return seg.upper() in REGION_CODE_SET or seg.lower() in REGION_NAME_SET


def _is_locationish(seg):
    return bool(RE_ARRANGEMENT.search(seg)) or bool(RE_LOCATION_CITY.search(seg))


def parse_company(segments):
    segments = _segments(segments)
    m = RE_COMPANY_FIELD.search(" | ".join(segments[:3]))
    if m:
        return _tidy_company(m.group(1))
    # Only the head segment can carry an unlabelled company. Scanning further turned the
    # role line into the company on 3 bronze rows ("Confidential (...)" -> "Senior AI/ML
    # Engineer..."), so the fallback stops at the first real segment.
    for raw in segments:
        if not raw.strip():
            continue
        if (RE_SENTENCE.search(raw) or RE_NONCOMPANY_START.search(raw.strip())
                or RE_DIGIT_START.search(raw.strip())):
            return None
        seg = _tidy_company(raw)
        if not seg:
            return None
        if len(seg) < 2 or len(seg.split()) > 12:
            return None
        if RE_REMOTE.search(seg) or RE_EMPLOYMENT.search(seg) or RE_URL_ANY.search(seg):
            return None
        if _is_region_exact(seg) or _is_locationish(seg):
            return None
        return seg
    return None


def parse_role(segments):
    segments = _segments(segments)
    m = RE_ROLE_FIELD.search(" | ".join(segments))
    if m:
        return m.group(1).strip(" -|,.")
    for raw in segments[1:3]:              # second and third segment
        cand = RE_JOB_SQUARE.sub("", raw).strip(" -|,.")
        if not cand or not (2 <= len(cand) <= 80):
            continue
        if len(cand.split()) > 10 or re.search(r"\d", cand):
            continue
        if RE_EMPLOYMENT.search(cand) or _is_locationish(cand) or RE_URL_ANY.search(cand):
            continue
        return cand
    return None


def parse_location(segments):
    segments = _segments(segments)
    m = RE_LOCATION_FIELD.search(" | ".join(segments))
    if m:
        loc = m.group(1).strip(" -|,.")
        if loc and len(loc) <= 60:
            return loc
    for raw in segments:
        seg = raw.strip(" -|,.")
        if not seg:
            continue
        if RE_REMOTE.match(seg) and len(seg) <= 80:
            return seg
        if RE_REMOTE.search(seg) and len(seg) <= 60 and len(seg.split()) <= 8:
            return seg
        m = RE_LOCATION_CITY.search(seg)
        if m:
            return m.group(1).strip()
    return None


def _currency(text, span_text):
    m = RE_CURRENCY.search(span_text) or RE_CURRENCY.search(text[:120])
    return CURRENCY_MAP.get(m.group(1)) if m else None


def parse_salary(text):
    """(salary_text, salary_min, salary_max, salary_mid, currency); NULLs when not parseable."""
    m = RE_RANGE.search(text)
    if m:
        a, b = _num(m.group(1)), _num(m.group(3))
        span = m.group(0)
        used_k = re.search(r"k\b", span) is not None
    else:
        m = RE_RANGE_K.search(text)
        if m:
            a, b = _num(m.group(1)), _num(m.group(2))
            span, used_k = m.group(0), True
        else:
            m = RE_SINGLE_K.search(text)
            if not m:
                return None, None, None, None, None
            v = _num(m.group(1)) * 1000.0
            if not (5000 <= v <= 500000):
                return None, None, None, None, None
            return m.group(0).strip(), v, v, v, _currency(text, m.group(0))

    lo, hi = (a, b) if a <= b else (b, a)
    cur = _currency(text, span)
    if used_k:
        scale = 1000.0
    elif RE_MONEY_CONTEXT.search(text) and hi <= 350:
        scale = 1000.0
    elif 1000 <= hi <= 400000:
        scale = 1.0
    else:
        return None, None, None, None, cur
    lo, hi = lo * scale, hi * scale
    if not (5000 <= lo <= 500000 and 5000 <= hi <= 500000) or (hi - lo) < 5000:
        return None, None, None, None, cur
    return span.strip(), lo, hi, (lo + hi) / 2.0, cur


SILVER_COLS = [
    ("posting_id", "varchar"),
    ("company", "varchar"),
    ("role_title", "varchar"),
    ("location", "varchar"),
    ("remote", "boolean"),
    ("salary_text", "varchar"),
    ("salary_min", "double"),
    ("salary_max", "double"),
    ("salary_mid", "double"),
    ("currency", "varchar"),
    ("posted_at", "varchar"),
    ("source_story_id", "varchar"),
    ("company_bucket", "varchar"),
    ("role_bucket", "varchar"),
    ("location_bucket", "varchar"),
    ("is_reply", "boolean"),
    ("_hash", "varchar"),
    ("_run_id", "varchar"),
    ("_conformed_at", "varchar"),
]


def _silver_coverage():
    """Coverage snapshot straight from silver (for the before/after log lines only)."""
    try:
        rows = trino_query(
            'SELECT count(*) AS total, count(company) AS company, count(role_title) AS role_title, '
            'count("location") AS loc, count_if(remote) AS remote_true, '
            'count(salary_text) AS salary_text, count(salary_mid) AS salary_range '
            'FROM %s' % SILVER_TABLE)
    except Exception as exc:                 # table absent on a first run
        return None, str(exc)
    return (rows[0] if rows else None), None


def _log_coverage(label, snap, n=None):
    if not snap:
        print("coverage %s: (table absent)" % label)
        return
    total = n or snap.get("total") or 0
    print("coverage %s: rows=%d company=%d/%d (%.2f%%) role=%d/%d (%.2f%%) "
          "location=%d/%d (%.2f%%) salary=%d/%d (%.2f%%)" % (
              label, total,
              snap.get("company", 0), total, pct(snap.get("company", 0), total),
              snap.get("role_title", 0), total, pct(snap.get("role_title", 0), total),
              snap.get("loc", 0), total, pct(snap.get("loc", 0), total),
              snap.get("salary_range", 0), total, pct(snap.get("salary_range", 0), total)))


def main():
    ap = argparse.ArgumentParser(description="Conform bronze HN comments into silver job postings.")
    ap.add_argument("--report-out", default=None, help="JSON report path (Kestra output file)")
    ap.add_argument("--rebuild", action="store_true",
                    help="DESTRUCTIVE: DROP and recreate silver.job_postings, then conform every "
                         "bronze row. Default is an incremental MERGE (new hashes only).")
    args = ap.parse_args()

    ensure_schemas()

    before, before_err = (None, None)
    if args.rebuild:
        before, before_err = _silver_coverage()
        print("WARNING: --rebuild DROPs and recreates %s; every bronze row is re-conformed. "
              "This is not the default mode." % SILVER_TABLE)
        _log_coverage("before", before)
        if before_err:
            print("coverage before: table could not be read (%s)" % before_err)
        trino_execute("DROP TABLE IF EXISTS %s" % SILVER_TABLE)
        create_table(SILVER_TABLE, SILVER_COLS, if_not_exists=False)
    else:
        create_table(SILVER_TABLE, SILVER_COLS)

    bronze_cols = ["id", "author", "created_at", "text", "parent_id", "story_id", "story_title",
                   "is_reply", "_hash"]
    rows_raw = trino_query("SELECT %s FROM lake.bronze.hn_comments" %
                           ", ".join('"%s"' % c for c in bronze_cols))
    total_bronze = len(rows_raw)

    now = dt.datetime.utcnow().isoformat(timespec="seconds") + "Z"
    rid = run_id()
    cov = {"company": 0, "role": 0, "location": 0, "remote": 0, "salary_text": 0, "salary_range": 0}
    rows, seen_hashes = [], set()
    for r in rows_raw:
        h = r["_hash"]
        if h in seen_hashes:                    # dedupe on _hash inside the run
            continue
        seen_hashes.add(h)
        text = clean_text(r.get("text") or "")
        segments = [s.strip() for s in text.split("|")]
        company = parse_company(segments)
        role = parse_role(segments)
        location = parse_location(segments)
        remote = bool(RE_REMOTE.search(text)) and not bool(RE_NOT_REMOTE.search(text))
        salary_text, smin, smax, smid, cur = parse_salary(text)
        if company: cov["company"] += 1
        if role: cov["role"] += 1
        if location: cov["location"] += 1
        if remote: cov["remote"] += 1
        if salary_text: cov["salary_text"] += 1
        if smid is not None: cov["salary_range"] += 1
        rows.append({
            "posting_id": r["id"], "company": company, "role_title": role, "location": location,
            "remote": bool(remote), "salary_text": salary_text, "salary_min": smin,
            "salary_max": smax, "salary_mid": smid, "currency": cur,
            "posted_at": (r.get("created_at") or "")[:10], "source_story_id": r.get("story_id"),
            "company_bucket": norm_company(company), "role_bucket": role_bucket(role),
            "location_bucket": ((location or "").split(",")[0].strip().lower() or None),
            "is_reply": bool(r.get("is_reply")), "_hash": h, "_run_id": rid, "_conformed_at": now,
        })

    existing = set() if args.rebuild else {
        e["_hash"] for e in trino_query('SELECT "_hash" FROM %s' % SILVER_TABLE)}
    new_rows = [r for r in rows if r["_hash"] not in existing]
    CHUNK = 200
    for i in range(0, len(new_rows), CHUNK):
        merge_rows(SILVER_TABLE, ["_hash"], new_rows[i:i + CHUNK])

    after, after_err = _silver_coverage()
    _log_coverage("after", after)
    if after_err:
        print("coverage after: table could not be read (%s)" % after_err)

    n = len(rows)
    rows_before = (before or {}).get("total", 0) if args.rebuild else len(existing)
    report = {
        "stage": "conform",
        "table": SILVER_TABLE,
        "bronze_rows_read": total_bronze,
        "deduped_rows_in_dataset": n,
        "rows_in_silver_before": rows_before,
        "rows_newly_inserted": len(new_rows),
        "parse_coverage": {
            "company": {"n": cov["company"], "pct": pct(cov["company"], n)},
            "role_title": {"n": cov["role"], "pct": pct(cov["role"], n)},
            "location": {"n": cov["location"], "pct": pct(cov["location"], n)},
            "remote_true": {"n": cov["remote"], "pct": pct(cov["remote"], n)},
            "salary_text_found": {"n": cov["salary_text"], "pct": pct(cov["salary_text"], n)},
            "salary_range_parsed": {"n": cov["salary_range"], "pct": pct(cov["salary_range"], n)},
        },
        "run_id": rid,
        "conformed_at": now,
    }
    if args.report_out:
        write_json(args.report_out, report)
    # scripts-plugin custom-output marker -> {{ outputs.conform.outputs.parse_coverage }}
    print('::{"outputs":{"parse_coverage":%s}}::' % json.dumps(report["parse_coverage"]))
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
