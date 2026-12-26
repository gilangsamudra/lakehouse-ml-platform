"""Deploy the repo state to the running lakehouse Kestra server.

One idempotent command:
  1. upload every pipeline script under scripts/ (except local tools) as namespace files,
     plus the dbt project under dbt/ for flows that own a dbt build step;
  2. PUT each flow YAML -> a new revision in its namespace;
  3. with --run: POST an execution, poll to a terminal state, print the execution id and
     per-task states (exit non-zero on failure).

Deploys every lane in FLOWS (job_market + apple_prices). Stdlib only. Interpreter is
`python` on this Windows host.

  python scripts/deploy_flows.py                        # upload files + push flows
  python scripts/deploy_flows.py --run                  # ... and run all flows to a terminal state
  python scripts/deploy_flows.py --run --flow apple_price_pipeline   # run just one flow
"""
import argparse
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.request
import uuid

BASE_URL = os.environ.get("KESTRA_URL", "http://localhost:8082")
API = BASE_URL + "/api/v1/main"
AUTH = "Basic " + base64.b64encode(
    ("%s:%s" % (os.environ.get("KESTRA_USER", "admin@kestra.io"),
                os.environ.get("KESTRA_PASSWORD", "Admin1234"))).encode()
).decode()

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPTS_DIR = os.path.join(REPO_ROOT, "scripts")
DBT_DIR = os.path.join(REPO_ROOT, "dbt")

# Each lane: namespace, flow id, flow yaml, and whether the flow's dbt_build task needs
# the dbt project uploaded as namespace files.
FLOWS = [
    {"namespace": "project01.job_market",
     "flow_id": "job_market_pipeline_v2",
     "yaml": "flows/job_market_pipeline_v2.yaml",
     "dbt": True},
    {"namespace": "project01.apple_prices",
     "flow_id": "apple_price_pipeline",
     "yaml": "flows/apple_price_pipeline.yaml",
     "dbt": True},
    {"namespace": "project01.tech_signals",
     "flow_id": "tech_signal_pipeline",
     "yaml": "flows/tech_signal_pipeline.yaml",
     "dbt": True},
    {"namespace": "project01.food_weather",
     "flow_id": "food_weather_pipeline",
     "yaml": "flows/food_weather_pipeline.yaml",
     "dbt": True},
]

# local tooling that must not land in the flow's task working dirs
SKIP_UPLOAD = {"deploy_flows.py", "verify_platform.py", "setup_superset.py",
               "setup_superset_apple.py", "setup_superset_tech.py",
               "setup_superset_food.py"}
# build artifacts + local dbt state that must not be uploaded
DBT_SKIP_DIRS = {"target", "logs", "__pycache__", "dbt_packages", "macros"}

TERMINAL_STATES = {"SUCCESS", "WARNING", "FAILED", "KILLING", "KILLED", "CANCELLED"}


def request(method, path, body=None, content_type=None, multipart=None):
    url = API + path
    if multipart is not None:
        boundary = uuid.uuid4().hex
        parts = b""
        for name, filename, content in multipart:
            parts += ("--%s\r\n" % boundary).encode()
            parts += ('Content-Disposition: form-data; name="%s"; filename="%s"\r\n'
                      % (name, filename)).encode()
            parts += b"Content-Type: application/octet-stream\r\n\r\n"
            parts += content + b"\r\n"
        parts += ("--%s--\r\n" % boundary).encode()
        body = parts
        content_type = "multipart/form-data; boundary=%s" % boundary
    req = urllib.request.Request(url, data=body, method=method)
    req.add_header("Authorization", AUTH)
    if content_type:
        req.add_header("Content-Type", content_type)
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            payload = resp.read()
            try:
                return resp.status, json.loads(payload)
            except (ValueError, json.decoder.JSONDecodeError):
                return resp.status, payload.decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")


def _upload(namespace, path, content):
    status, resp = request(
        "POST", "/namespaces/%s/files?path=%s" % (namespace, urllib.request.quote(path)),
        multipart=[("fileContent", os.path.basename(path), content)])
    if status != 200:
        print("FAIL   %s -> HTTP %s: %s" % (path, status, resp))
        return False
    print("upload %s (%d bytes)" % (path, len(content)))
    return True


def upload_scripts(namespace):
    names = sorted(f for f in os.listdir(SCRIPTS_DIR) if f.endswith(".py"))
    ok = True
    for name in names:
        if name in SKIP_UPLOAD:
            print("skip   scripts/%s (local tool, not uploaded)" % name)
            continue
        path = "scripts/%s" % name
        with open(os.path.join(SCRIPTS_DIR, name), "rb") as f:
            content = f.read()
        ok = _upload(namespace, path, content) and ok
    return ok


def upload_dbt(namespace):
    ok = True
    for dirpath, dirnames, filenames in os.walk(DBT_DIR):
        dirnames[:] = [d for d in dirnames if d not in DBT_SKIP_DIRS]
        for fn in filenames:
            if fn in (".user.yml",):
                continue
            full = os.path.join(dirpath, fn)
            rel = os.path.relpath(full, REPO_ROOT).replace("\\", "/")
            with open(full, "rb") as f:
                content = f.read()
            ok = _upload(namespace, rel, content) and ok
    return ok


def upload_namespace_files(namespace, include_dbt):
    ok = upload_scripts(namespace)
    if include_dbt:
        ok = upload_dbt(namespace) and ok
    return ok


REQUIRED_ENV = ("S3_ACCESS_KEY", "S3_SECRET_KEY", "POSTGRES_USER", "POSTGRES_PASSWORD")


def render_flow(source):
    """Substitute __PLACEHOLDER__ tokens from the deployer's environment.

    Kestra's `{{ envs.X }}` namespace is filtered by the server's env-vars allowlist, so
    the stage credentials are rendered into the pushed flow instead. The file in git keeps
    the placeholders; only the server copy carries values.
    """
    text = source.decode("utf-8")
    for key in REQUIRED_ENV:
        val = os.environ.get(key)
        if not val:
            print("FAIL   %s is not set in the deployer environment" % key)
            return None
        text = text.replace("__%s__" % key, val)
    return text.encode("utf-8")


def push_flow(flow):
    namespace, flow_id, yaml = flow["namespace"], flow["flow_id"], flow["yaml"]
    with open(os.path.join(REPO_ROOT, yaml), "rb") as f:
        source = render_flow(f.read())
    if source is None:
        return None
    status, resp = request("PUT", "/flows/%s/%s" % (namespace, flow_id), body=source,
                           content_type="application/x-yaml")
    if status in (404, 400):
        status, resp = request("POST", "/flows", body=source, content_type="application/x-yaml")
    if status != 200:
        print("FAIL   flow push -> HTTP %s: %s" % (status, resp))
        return None
    print("flow   %s.%s -> revision %s" % (namespace, flow_id, resp["revision"]))
    return resp


def trigger_execution(flow, dt_value=None):
    namespace, flow_id = flow["namespace"], flow["flow_id"]
    suffix = "?dt=%s" % dt_value if dt_value else ""
    status, resp = request("POST", "/executions/%s/%s%s" % (namespace, flow_id, suffix))
    if status not in (200, 202):
        print("FAIL   trigger -> HTTP %s: %s" % (status, resp))
        return None
    print("exec   %s" % resp["id"])
    return resp["id"]


def get_execution(exec_id):
    status, resp = request("GET", "/executions/%s" % exec_id)
    if status != 200:
        print("FAIL   execution lookup -> HTTP %s: %s" % (status, resp))
        return None
    return resp


def wait_for_execution(exec_id, timeout_s=2400, poll_s=5):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        execution = get_execution(exec_id)
        if execution is None:
            return None
        state = execution["state"]["current"]
        if state in TERMINAL_STATES:
            return execution
        print("... %s" % state, flush=True)
        time.sleep(poll_s)
    print("TIMEOUT waiting for execution %s" % exec_id)
    return get_execution(exec_id)


def _state(x):
    """Kestra returns state as either a string or {current, histories} - handle both."""
    if isinstance(x, dict):
        return x.get("current", "?")
    return str(x)


def report(execution):
    print("\nexecution %s  state=%s  flowRevision=%s" % (
        execution["id"], _state(execution["state"]), execution.get("flowRevision")))
    print("%-12s %-20s %s" % ("state", "task", "message"))
    for tr in execution.get("taskRunList", []):
        msg = ""
        attempts = tr.get("attempts") or []
        if attempts:
            last = attempts[-1]
            st = last.get("state") or {}
            if isinstance(st, dict):
                hist = st.get("histories") or []
                if hist:
                    msg = (hist[-1] or {}).get("error", "") or ""
        print("%-12s %-20s %s" % (_state(tr["state"]), tr.get("taskId") or tr["id"], msg))
    return execution


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", action="store_true")
    ap.add_argument("--dt", default=None, help="run input dt (defaults to the flow's own default)")
    ap.add_argument("--poll", type=int, default=5)
    ap.add_argument("--flow", default=None,
                    help="only deploy/run this flow id (default: all flows in FLOWS)")
    args = ap.parse_args()

    flows = [f for f in FLOWS if (args.flow is None or f["flow_id"] == args.flow)]
    if not flows:
        sys.exit("no flow matching --flow %s" % args.flow)

    for flow in flows:
        print("=== deploy %s.%s ===" % (flow["namespace"], flow["flow_id"]))
        if not upload_namespace_files(flow["namespace"], flow["dbt"]):
            sys.exit(1)
        if push_flow(flow) is None:
            sys.exit(1)

    if not args.run:
        return

    failed = False
    for flow in flows:
        exec_id = trigger_execution(flow, args.dt)
        if exec_id is None:
            failed = True
            continue
        execution = wait_for_execution(exec_id, poll_s=args.poll)
        if execution is None:
            failed = True
            continue
        report(execution)
        if execution["state"]["current"] not in ("SUCCESS", "WARNING"):
            failed = True
    if failed:
        sys.exit(2)


if __name__ == "__main__":
    main()
