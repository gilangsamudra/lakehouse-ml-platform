"""Shared helpers for the apple_prices lane (namespace project01.apple_prices).

Pure parsing + one typed upsert used by both apple_ingest.py and apple_conform.py.
The generic lakehouse helpers (s3_client, create_table, merge_rows, table_types, ...)
live in common.py and are NOT re-implemented here; apple_ingest/apple_conform import
them from common exactly like the job_market stages do.

Config parsing has two sources, in the order the SPEC dictates:
  1. product_name  (per-SKU page `productSimpleResult.data.name`, e.g.
     "Mac mini: Apple M6 chip with 12-core CPU and 12-core GPU, 16GB, 256GB SSD - Silver")
  2. the family `variants[].attribute[]` block (labels Konektivitas/Warna/Penyimpanan/
     Memori/Prosesor) as the fallback - it is the only source that carries
     `connectivity`, and the only source for a configurable SKU (Mac Studio M3 Ultra)
     whose per-SKU page has no productSimpleResult.
"""
import json
import re

# --- availability URL -> lane enum (SPEC section 2, Critical note) --------------
def map_availability(url):
    """Map the schema.org availability URL to in_stock/out_of_stock/preorder/unknown.

    quantity_and_stock_status is deliberately ignored (it is 0 even for on-sale units);
    the JSON-LD availability URL is the source of truth.
    """
    if not url:
        return "unknown"
    u = url.lower()
    if "outofstock" in u:
        return "out_of_stock"
    if "preorder" in u:
        return "preorder"
    if "instock" in u:
        return "in_stock"
    return "unknown"


# Warna attribute values are hex swatches; map the known ones to names.
HEX_COLOR = {"#f0f2f2": "Silver", "#f5f5f7": "Silver", "#e8e8ed": "Silver"}

# "Apple M6 chip" / "Apple M5 Pro chip" / "Apple M4 Max chip" / "Apple M3 Ultra Chip"
RE_CHIP = re.compile(r"Apple\s+(M\d+(?:\s+(?:Pro|Max|Ultra))?)\s+[Cc]hip")
# cores appear as "12-core CPU" or "CPU 12-Core"; handle both orders.
RE_CPU = re.compile(r"(?:(\d+)\s*-\s*[Cc]ore\s+CPU|CPU\s+(\d+)\s*-\s*[Cc]ore)")
RE_GPU = re.compile(r"(?:(\d+)\s*-\s*[Cc]ore\s+GPU|GPU\s+(\d+)\s*-\s*[Cc]ore)")
# "16GB, 256GB SSD" and "36GB, 512GB" both parse to (ram, ssd).
RE_RAM_SSD = re.compile(r"(\d+)\s*GB\s*,\s*(\d+)\s*GB")
RE_COLOR = re.compile(r"(?:-\s*|\s*,\s*)([A-Za-z][A-Za-z ]+?)\s*$")


def _int(m, i):
    return int(m.group(i)) if m and m.group(i) is not None else None


def parse_chip(text):
    if not text:
        return None
    m = RE_CHIP.search(text)
    return m.group(1) if m else None


def parse_cores(text):
    if not text:
        return None, None
    cpu = RE_CPU.search(text)
    gpu = RE_GPU.search(text)
    cpu = (int(cpu.group(1)) if cpu.group(1) else int(cpu.group(2))) if cpu else None
    gpu = (int(gpu.group(1)) if gpu.group(1) else int(gpu.group(2))) if gpu else None
    return cpu, gpu


def parse_storage_gb(value):
    """'256 GB' -> 256, '1 TB' -> 1024."""
    if not value:
        return None
    m = re.match(r"(\d+)\s*(GB|TB)", str(value).strip(), re.I)
    if not m:
        return None
    n = int(m.group(1))
    return n * 1024 if m.group(2).upper() == "TB" else n


def parse_color(name):
    if not name:
        return None
    m = RE_COLOR.search(name)
    if not m:
        return None
    c = m.group(1).strip()
    return c if c.lower() not in ("ssd", "gb", "tb") else None


def parse_product_name(name):
    """Parse the per-SKU config name into chip/cores/ram/ssd/color (None where absent)."""
    if not name:
        return {}
    cpu, gpu = parse_cores(name)
    ram_ssd = RE_RAM_SSD.search(name)
    return {
        "chip": parse_chip(name),
        "cpu_cores": cpu,
        "gpu_cores": gpu,
        "ram_gb": _int(ram_ssd, 1),
        "ssd_gb": _int(ram_ssd, 2),
        "color": parse_color(name),
    }


def parse_attributes(attrs):
    """Parse the family `variants[].attribute[]` block (dict label -> value)."""
    if not attrs:
        return {}
    proc = attrs.get("Prosesor")
    cpu, gpu = parse_cores(proc) if proc else (None, None)
    warna = (attrs.get("Warna") or "").strip().lower()
    return {
        "chip": parse_chip(proc),
        "cpu_cores": cpu,
        "gpu_cores": gpu,
        "ram_gb": parse_storage_gb(attrs.get("Memori")),
        "ssd_gb": parse_storage_gb(attrs.get("Penyimpanan")),
        "color": HEX_COLOR.get(warna),
        "connectivity": attrs.get("Konektivitas") or None,
    }


def _first(*vals):
    return next((v for v in vals if v is not None), None)


def build_config(product_name, attrs):
    """Merge the two parse sources: product_name primary, attribute[] fallback."""
    pn = parse_product_name(product_name)
    at = parse_attributes(attrs)
    return {
        "chip": _first(pn.get("chip"), at.get("chip")),
        "cpu_cores": _first(pn.get("cpu_cores"), at.get("cpu_cores")),
        "gpu_cores": _first(pn.get("gpu_cores"), at.get("gpu_cores")),
        "ram_gb": _first(pn.get("ram_gb"), at.get("ram_gb")),
        "ssd_gb": _first(pn.get("ssd_gb"), at.get("ssd_gb")),
        "color": _first(pn.get("color"), at.get("color")),
        "connectivity": at.get("connectivity"),
    }


def fmt_storage(gb):
    if gb is None:
        return None
    if gb >= 1024 and gb % 1024 == 0:
        return "%dTB" % (gb // 1024)
    return "%dGB" % gb


def config_label(cfg):
    """'16GB/256GB/Silver' style label (the SPEC's example)."""
    parts = [cfg.get("ram_gb") and ("%dGB" % cfg["ram_gb"]),
             fmt_storage(cfg.get("ssd_gb")), cfg.get("color")]
    return "/".join(p for p in parts if p) or None


def product_line(family_slug):
    return "mac_mini" if (family_slug or "").startswith("mac-mini") else "mac_studio"


# --- typed upsert -------------------------------------------------------------
def upsert_rows(table, key_cols, rows):
    """Typed MERGE upsert: MATCHED rows are UPDATED, unmatched rows INSERTed.

    Same type-casting contract as common.merge_rows (casts every value to the target
    column's declared type), so it is safe against NULL-in-batch type drift. Used for
    lake.silver.apple_skus (one row per sku) so last_seen_at / is_active stay current.
    """
    from common import ident, sql_str, table_types, trino_execute, _trino_type

    if not rows:
        return None
    cols = list(rows[0].keys())
    existing = table_types(table)
    col_types = {}
    for c in cols:
        if c in existing:
            col_types[c] = existing[c]
            continue
        seen = {_trino_type(r.get(c)) for r in rows}
        seen.discard(None)
        if not seen or seen <= {"varchar"}:
            col_types[c] = "varchar"
        elif seen <= {"bigint"}:
            col_types[c] = "bigint"
        elif seen <= {"bigint", "double"}:
            col_types[c] = "double"
        elif seen <= {"boolean"}:
            col_types[c] = "boolean"
        else:
            col_types[c] = "varchar"
    vals = []
    for r in rows:
        vals.append("SELECT " + ", ".join(
            "CAST(%s AS %s) AS %s" % (sql_str(r.get(c)), col_types[c], ident(c))
            for c in cols))
    using = " UNION ALL ".join(vals)
    on = " AND ".join("t.%s = s.%s" % (ident(c), ident(c)) for c in key_cols)
    update_cols = [c for c in cols if c not in key_cols]
    update_set = ", ".join("%s = s.%s" % (ident(c), ident(c)) for c in update_cols)
    insert_cols = ", ".join(ident(c) for c in cols)
    insert_vals = ", ".join("s.%s" % ident(c) for c in cols)
    sql = ("MERGE INTO %s t USING (%s) s ON %s "
           "WHEN MATCHED THEN UPDATE SET %s "
           "WHEN NOT MATCHED THEN INSERT (%s) VALUES (%s)"
           % (table, using, on, update_set, insert_cols, insert_vals))
    return trino_execute(sql)


def json_loads_maybe(raw):
    """Parse a payload_json string that may be the literal 'null' / empty."""
    if not raw:
        return None
    try:
        return json.loads(raw)
    except (ValueError, TypeError):
        return None
