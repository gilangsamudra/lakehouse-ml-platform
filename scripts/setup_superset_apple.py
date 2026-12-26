"""Provision the Superset side of the apple_prices lane: datasets + one dashboard.

Same shape as setup_superset.py (login -> dataset create/refresh -> chart create ->
dashboard create). Idempotent: rerunning deletes the dashboard it owns (by slug) and its
charts (by the CHART_MARKER in `description`), then recreates them.

  python scripts/setup_superset_apple.py          # build/refresh
  python scripts/setup_superset_apple.py --check  # print what exists, change nothing
"""
import argparse
import http.cookiejar
import json
import os
import sys
import urllib.error
import urllib.request

BASE = os.environ.get("SUPERSET_URL", "http://localhost:8089")
USER = os.environ.get("SUPERSET_USER", "admin")
PASSWORD = os.environ.get("SUPERSET_PASSWORD", "admin")
DB_NAME = "lakehouse_trino"
SQLALCHEMY_URI = os.environ.get("SUPERSET_TRINO_URI", "trino://admin@trino:8080/lake")
DASH_SLUG = "apple-price-tracker"
CHART_MARKER = "app:apple_prices"

_state = {"token": None, "csrf": None}
COOKIES = http.cookiejar.CookieJar()
OPENER = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(COOKIES))


def call(method, path, body=None, expect=(200, 201), raw=False):
    url = BASE + path
    data = None
    headers = {"Content-Type": "application/json"}
    if body is not None:
        data = json.dumps(body).encode()
    if _state["token"]:
        headers["Authorization"] = "Bearer " + _state["token"]
    if _state["csrf"] and method in ("POST", "PUT", "DELETE"):
        headers["X-CSRFToken"] = _state["csrf"]
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with OPENER.open(req, timeout=120) as r:
            payload = r.read().decode() or "{}"
            return r.status, (payload if raw else json.loads(payload))
    except urllib.error.HTTPError as e:
        payload = e.read().decode()
        try:
            parsed = json.loads(payload)
        except Exception:
            parsed = payload
        if e.code not in expect:
            print("  HTTP %s %s %s -> %s" % (e.code, method, path, str(parsed)[:400]))
        return e.code, parsed


def login():
    code, d = call("POST", "/api/v1/security/login",
                   {"username": USER, "password": PASSWORD, "provider": "db", "refresh": False})
    if code != 200:
        sys.exit("login failed: %s" % d)
    _state["token"] = d["access_token"]
    code, d = call("GET", "/api/v1/security/csrf_token/")
    _state["csrf"] = d.get("result")


def ensure_database():
    code, d = call("GET", "/api/v1/database/?q=(page:0,page_size:100)")
    for row in (d.get("result") or []):
        if row.get("database_name") == DB_NAME:
            print("database  %s -> id %s (exists)" % (DB_NAME, row["id"]))
            return row["id"]
    code, d = call("POST", "/api/v1/database/", {
        "database_name": DB_NAME,
        "sqlalchemy_uri": SQLALCHEMY_URI,
        "engine": "trino",
        "expose_in_sqllab": True,
        "allow_run_async": False,
        "allow_ctas": False,
        "allow_cvas": False,
        "allow_dml": False,
    })
    if code not in (200, 201):
        sys.exit("database create failed: %s" % d)
    print("database  %s -> id %s (created)" % (DB_NAME, d["id"]))
    return d["id"]


def ensure_dataset(db_id, schema, table):
    code, d = call("GET", "/api/v1/dataset/?q=(page:0,page_size:200)")
    for row in (d.get("result") or []):
        if (row.get("schema") == schema and row.get("table_name") == table
                and row.get("database", {}).get("id") == db_id):
            call("PUT", "/api/v1/dataset/%s/refresh" % row["id"])
            print("dataset   %s.%s -> id %s (exists, refreshed)" % (schema, table, row["id"]))
            return row["id"]
    code, d = call("POST", "/api/v1/dataset/", {
        "database": db_id, "schema": schema, "table_name": table})
    if code not in (200, 201):
        sys.exit("dataset %s.%s failed: %s" % (schema, table, d))
    ds_id = d["id"]
    call("PUT", "/api/v1/dataset/%s/refresh" % ds_id)
    print("dataset   %s.%s -> id %s (created)" % (schema, table, ds_id))
    return ds_id


def delete_existing():
    code, d = call("GET", "/api/v1/dashboard/?q=(page:0,page_size:200)")
    for row in (d.get("result") or []):
        if row.get("slug") == DASH_SLUG:
            call("DELETE", "/api/v1/dashboard/%s" % row["id"])
            print("dashboard %s deleted (id %s)" % (DASH_SLUG, row["id"]))
    code, d = call("GET", "/api/v1/chart/?q=(page:0,page_size:300)")
    for row in (d.get("result") or []):
        if CHART_MARKER in (row.get("description") or ""):
            call("DELETE", "/api/v1/chart/%s" % row["id"])
            print("chart     %s deleted" % row.get("slice_name"))


def make_chart(ds_id, name, viz_type, params):
    body = {
        "slice_name": name,
        "description": CHART_MARKER,
        "viz_type": viz_type,
        "datasource_id": ds_id,
        "datasource_type": "table",
        "params": json.dumps(params),
    }
    code, d = call("POST", "/api/v1/chart/", body)
    if code not in (200, 201):
        sys.exit("chart %s failed: %s" % (name, d))
    print("chart     %-28s id %s" % (name, d["id"]))
    return d["id"]


def build(daily_ds, latest_ds):
    c1 = make_chart(daily_ds, "Price over time", "echarts_timeseries_line", {
        "datasource": "%s__table" % daily_ds,
        "viz_type": "echarts_timeseries_line",
        "x_axis": "price_date",
        "time_grain_sqla": None,
        "metrics": [{"expressionType": "SQL", "sqlExpression": "MAX(price_idr)",
                     "label": "price_idr"}],
        "groupby": ["sku"],
        "adhoc_filters": [],
        "row_limit": 1000,
        "x_axis_sort": "price_date",
        "x_axis_sort_asc": True,
        "y_axis_format": ",d",
        "show_legend": True,
        "x_axis_label_rotation": 45,
    })
    c2 = make_chart(latest_ds, "Latest per SKU", "table", {
        "datasource": "%s__table" % latest_ds,
        "viz_type": "table",
        "query_mode": "raw",
        "all_columns": ["sku", "chip", "ram_gb", "ssd_gb", "price_idr", "pct_vs_launch"],
        "order_by_cols": '["price_idr", true]',
        "row_limit": 50,
        "page_length": 10,
        "show_cell_bars": False,
    })
    c3 = make_chart(latest_ds, "Price vs launch by SKU", "echarts_timeseries_bar", {
        "datasource": "%s__table" % latest_ds,
        "viz_type": "echarts_timeseries_bar",
        "x_axis": "sku",
        "time_grain_sqla": None,
        "metrics": [{"expressionType": "SQL", "sqlExpression": "MAX(pct_vs_launch)",
                     "label": "pct_vs_launch"}],
        "groupby": [],
        "adhoc_filters": [],
        "row_limit": 100,
        "x_axis_sort": "sku",
        "x_axis_sort_asc": True,
        "y_axis_format": ".2f",
        "show_legend": False,
        "x_axis_label_rotation": 45,
    })
    return [c1, c2, c3]


def build_dashboard(chart_ids):
    names = ["Price over time", "Latest per SKU", "Price vs launch by SKU"]
    positions = {
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"], "parents": []},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": ["ROW-1", "ROW-2"],
                    "parents": ["ROOT_ID"]},
    }
    # line chart spans row 1 on its own
    positions["CHART-1"] = {
        "type": "CHART", "id": "CHART-1", "children": [],
        "parents": ["ROOT_ID", "GRID_ID", "ROW-1"],
        "meta": {"chartId": chart_ids[0], "sliceName": names[0], "width": 12, "height": 50,
                 "uuid": "chart-%d" % chart_ids[0]},
    }
    positions["ROW-1"] = {"type": "ROW", "id": "ROW-1", "children": ["CHART-1"],
                          "parents": ["ROOT_ID", "GRID_ID"],
                          "meta": {"background": "BACKGROUND_TRANSPARENT"}}
    row2 = []
    for i, cid in enumerate(chart_ids[1:]):
        key = "CHART-%d" % (i + 2)
        positions[key] = {
            "type": "CHART", "id": key, "children": [],
            "parents": ["ROOT_ID", "GRID_ID", "ROW-2"],
            "meta": {"chartId": cid, "sliceName": names[i + 1], "width": 6, "height": 50,
                     "uuid": "chart-%d" % cid},
        }
        row2.append(key)
    positions["ROW-2"] = {"type": "ROW", "id": "ROW-2", "children": row2,
                          "parents": ["ROOT_ID", "GRID_ID"],
                          "meta": {"background": "BACKGROUND_TRANSPARENT"}}
    body = {
        "dashboard_title": "Apple price tracker",
        "slug": DASH_SLUG,
        "published": True,
        "json_metadata": json.dumps({"positions": positions,
                                     "default_filters": "{}",
                                     "color_scheme": "supersetColors"}),
    }
    code, d = call("POST", "/api/v1/dashboard/", body)
    if code not in (200, 201):
        sys.exit("dashboard failed: %s" % d)
    dash_id = d["id"]
    # POST does not walk `positions` into dashboard.slices; PUT runs set_dash_metadata.
    code, d = call("PUT", "/api/v1/dashboard/%s" % dash_id, body)
    if code != 200:
        sys.exit("dashboard link failed: %s" % d)
    print("dashboard %s -> id %s (linked)" % (DASH_SLUG, dash_id))
    return dash_id


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true")
    args = ap.parse_args()
    login()
    if args.check:
        for path in ("/api/v1/database/?q=(page:0,page_size:100)",
                     "/api/v1/dataset/?q=(page:0,page_size:200)",
                     "/api/v1/chart/?q=(page:0,page_size:300)",
                     "/api/v1/dashboard/?q=(page:0,page_size:200)"):
            code, d = call("GET", path)
            print(path.split("?")[0], "->", d.get("count"))
        return
    db_id = ensure_database()
    daily = ensure_dataset(db_id, "gold", "apple_price_daily")
    latest = ensure_dataset(db_id, "gold", "apple_price_latest")
    delete_existing()
    charts = build(daily, latest)
    build_dashboard(charts)


if __name__ == "__main__":
    main()
