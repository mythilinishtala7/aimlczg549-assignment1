"""Sub-Objective 2 - API access to application details.

Prefect Cloud exposes a built-in REST API. Nothing here is custom server code:
these are the orchestrator's own endpoints, queried to retrieve details about
the deployed application.

    3.1  Retrieve key application details via built-in APIs
    3.2  Display at least four application details
    3.3  Verify appropriate HTTP status codes, including failure cases

Run:  python -m src.api_demo             read details, check status codes
      python -m src.api_demo --trigger   also start a flow run (HTTP 201)

The API URL and key come from .env if set, otherwise from the profile created
by `prefect cloud login`.
"""
from __future__ import annotations

import argparse
import sys
from typing import Any

import httpx
from dotenv import load_dotenv

from src.config import PROJECT_ROOT

load_dotenv(PROJECT_ROOT / ".env")

from prefect.settings import get_current_settings  # noqa: E402  (after .env)

_api = get_current_settings().api
BASE_URL = str(_api.url or "").rstrip("/")
API_KEY = _api.key.get_secret_value() if _api.key else ""
IS_CLOUD = "api.prefect.cloud" in BASE_URL
HEADERS = {"Content-Type": "application/json"}
if API_KEY:
    HEADERS["Authorization"] = f"Bearer {API_KEY}"

# A workspace can hold other projects, so every query is limited to this one.
FLOW_NAME = "airbnb-pricing-pipeline"
DEPLOYMENT_NAME = "airbnb-pricing-every-2-min"
THIS_DEPLOYMENT = {"deployments": {"name": {"any_": [DEPLOYMENT_NAME]}}}

# Matches nothing: used before the first run exists, so that other projects'
# runs are never shown, and for the 404 check.
NO_ID = "00000000-0000-0000-0000-000000000000"

PASS, FAIL = "PASS", "FAIL"


def _call(method: str, path: str, expected: int,
          json_body: dict | None = None,
          headers: dict | None = None) -> tuple[int, Any, str]:
    """Issue one request and check the status code against what we expect."""
    url = f"{BASE_URL}{path}"
    response = httpx.request(method, url, headers=headers or HEADERS,
                             json=json_body, timeout=30.0)
    verdict = PASS if response.status_code == expected else FAIL
    try:
        payload = response.json()
    except Exception:
        payload = response.text
    return response.status_code, payload, verdict


def _section(n: int, title: str, method: str, path: str) -> None:
    print(f"\n{'=' * 78}\n{n}. {title}\n   {method} {path}\n{'-' * 78}")


def main(trigger: bool = False) -> int:
    if not BASE_URL or (IS_CLOUD and not API_KEY):
        print("No Prefect API configured. Run `prefect cloud login` (see README).",
              file=sys.stderr)
        return 1

    print(f"Prefect REST API\nBase URL: {BASE_URL}")
    results: list[tuple[str, int, int, str]] = []

    # --- 1. Service health (no body) ------------------------------------
    _section(1, "Service health", "GET", "/health")
    code, body, verdict = _call("GET", "/health", 200)
    print(f"   HTTP {code} [{verdict}]   response: {body}")
    results.append(("GET /health", 200, code, verdict))

    # --- 2. Flow metadata -----------------------------------------------
    _section(2, "Flow metadata", "POST", "/flows/filter")
    code, body, verdict = _call("POST", "/flows/filter", 200, {
        "limit": 5, "flows": {"name": {"any_": [FLOW_NAME]}},
    })
    print(f"   HTTP {code} [{verdict}]   {len(body)} flow(s)")
    for flow in body:
        print(f"     name       : {flow['name']}")
        print(f"     id         : {flow['id']}")
        print(f"     created    : {flow['created']}")
    results.append(("POST /flows/filter", 200, code, verdict))

    # --- 3. Deployment and its schedule ---------------------------------
    _section(3, "Deployment and schedule", "POST", "/deployments/filter")
    code, body, verdict = _call("POST", "/deployments/filter", 200,
                                {"limit": 5, **THIS_DEPLOYMENT})
    print(f"   HTTP {code} [{verdict}]   {len(body)} deployment(s)")
    deployment_id = None
    for dep in body:
        deployment_id = dep["id"]
        print(f"     name       : {dep['name']}")
        print(f"     id         : {dep['id']}")
        print(f"     status     : {dep.get('status')}")
        print(f"     version    : {dep.get('version')}")
        print(f"     tags       : {', '.join(dep.get('tags') or [])}")
        for sched in dep.get("schedules") or []:
            interval = sched["schedule"].get("interval")
            print(f"     schedule   : every {interval:.0f}s "
                  f"(active={sched.get('active')})")
    results.append(("POST /deployments/filter", 200, code, verdict))

    # --- 4. Flow run history --------------------------------------------
    _section(4, "Flow run history", "POST", "/flow_runs/filter")
    code, body, verdict = _call("POST", "/flow_runs/filter", 200, {
        "limit": 5, "sort": "START_TIME_DESC", **THIS_DEPLOYMENT,
        "flow_runs": {"state": {"type": {"any_": ["COMPLETED", "RUNNING", "FAILED"]}}},
    })
    print(f"   HTTP {code} [{verdict}]   {len(body)} run(s)")
    run_id = None
    for run in body:
        run_id = run_id or run["id"]
        print(f"     {run['name']:<24} {run['state']['name']:<10} "
              f"{run.get('total_run_time', 0):>6.1f}s   {run.get('start_time')}")
    results.append(("POST /flow_runs/filter", 200, code, verdict))

    # --- 5. Task-level detail -------------------------------------------
    _section(5, "Task runs within a flow run", "POST", "/task_runs/filter")
    code, body, verdict = _call("POST", "/task_runs/filter", 200, {
        "limit": 20, "sort": "EXPECTED_START_TIME_ASC",
        "task_runs": {"flow_run_id": {"any_": [run_id or NO_ID]}},
    })
    print(f"   HTTP {code} [{verdict}]   {len(body)} task run(s)")
    for t in body[:16]:
        print(f"     {t['name']:<36} {t['state']['name']:<10} "
              f"{t.get('total_run_time', 0):>6.2f}s")
    results.append(("POST /task_runs/filter", 200, code, verdict))

    # --- 6. Logged activity ---------------------------------------------
    _section(6, "Logged activity detail", "POST", "/logs/filter")
    code, body, verdict = _call("POST", "/logs/filter", 200, {
        "limit": 10, "sort": "TIMESTAMP_DESC",
        "logs": {"flow_run_id": {"any_": [run_id or NO_ID]}},
    })
    print(f"   HTTP {code} [{verdict}]   {len(body)} log line(s)")
    for entry in body[:8]:
        print(f"     [{entry['level']}] {entry['message'][:88]}")
    results.append(("POST /logs/filter", 200, code, verdict))

    # --- 7. Artifacts published by the pipeline -------------------------
    _section(7, "Artifacts published by the pipeline", "POST", "/artifacts/filter")
    code, body, verdict = _call("POST", "/artifacts/filter", 200, {
        "limit": 20,
        "artifacts": {"flow_run_id": {"any_": [run_id or NO_ID]}},
    })
    print(f"   HTTP {code} [{verdict}]   {len(body)} artifact(s)")
    for art in sorted(body, key=lambda a: a.get("key") or ""):
        print(f"     {art['type']:<9} {art.get('key'):<26} "
              f"{(art.get('description') or '')[:40]}")
    results.append(("POST /artifacts/filter", 200, code, verdict))

    # --- 8. Single deployment by id -------------------------------------
    if deployment_id:
        _section(8, "Single deployment by id", "GET", f"/deployments/{deployment_id}")
        code, body, verdict = _call("GET", f"/deployments/{deployment_id}", 200)
        print(f"   HTTP {code} [{verdict}]   name: {body.get('name')}  "
              f"entrypoint: {body.get('entrypoint')}")
        results.append((f"GET /deployments/{{id}}", 200, code, verdict))

    # --- 9. Failure case: bad credentials -> 401 ------------------------
    # A local Prefect server has no authentication, so this is Cloud-only.
    if IS_CLOUD:
        _section(9, "Failure case - invalid token", "POST", "/flows/filter")
        code, body, verdict = _call("POST", "/flows/filter", 401, {"limit": 1},
                                    headers={"Authorization": "Bearer pnu_invalid_key",
                                             "Content-Type": "application/json"})
        print(f"   HTTP {code} [{verdict}]   response: {body}")
        results.append(("POST /flows/filter (bad token)", 401, code, verdict))

    # --- 10. Failure case: unknown id -> 404 ----------------------------
    missing = "00000000-0000-0000-0000-000000000000"
    _section(10, "Failure case - unknown deployment id", "GET",
             f"/deployments/{missing}")
    code, body, verdict = _call("GET", f"/deployments/{missing}", 404)
    print(f"   HTTP {code} [{verdict}]   response: {body}")
    results.append(("GET /deployments/{unknown}", 404, code, verdict))

    # --- 11. Failure case: invalid body -> 422 --------------------------
    _section(11, "Failure case - invalid request body", "POST", "/flow_runs/filter")
    code, body, verdict = _call("POST", "/flow_runs/filter", 422, {"limit": "many"})
    print(f"   HTTP {code} [{verdict}]   response: {str(body)[:150]}")
    results.append(("POST /flow_runs/filter (bad body)", 422, code, verdict))

    # --- 12. Start a flow run -> 201 ------------------------------------
    if trigger and deployment_id:
        path = f"/deployments/{deployment_id}/create_flow_run"
        _section(12, "Start a flow run", "POST", path)
        code, body, verdict = _call("POST", path, 201, {})
        name = body.get("name") if isinstance(body, dict) else body
        print(f"   HTTP {code} [{verdict}]   new run: {name}")
        results.append(("POST /deployments/{id}/create_flow_run", 201, code, verdict))

    # --- Summary ---------------------------------------------------------
    print(f"\n{'=' * 78}\nSTATUS CODE VERIFICATION\n{'=' * 78}")
    print(f"{'Request':<40}{'Expected':>9}{'Actual':>8}{'Result':>9}")
    for name, expected, actual, verdict in results:
        print(f"{name:<40}{expected:>9}{actual:>8}{verdict:>9}")

    failed = [r for r in results if r[3] == FAIL]
    print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Prefect REST API checks")
    parser.add_argument("--trigger", action="store_true", help="start a flow run")
    raise SystemExit(main(parser.parse_args().trigger))
