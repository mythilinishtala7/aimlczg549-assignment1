# Sub-Objective 2 — API Access

Prefect Cloud ships a REST API covering every object it manages. None of the
endpoints below are custom server code: they are the orchestrator's **built-in**
APIs, which is exactly what Activity 3.1 asks for.

Base URL (both IDs are visible in the dashboard URL):

```
https://api.prefect.cloud/api/accounts/<ACCOUNT_ID>/workspaces/<WORKSPACE_ID>
```

Auth is a bearer token: `Authorization: Bearer <PREFECT_API_KEY>`.

Note the convention: **list endpoints are `POST .../filter`, not `GET`.** The
filter criteria travel in a JSON body, so a GET would have nowhere to put them.
Sending GET to `/flows/filter` returns `405 Method Not Allowed`.

## Application details retrieved (Activity 3.2 asks for at least four)

| # | Detail | Endpoint | Returns |
|---|---|---|---|
| 1 | Flow metadata | `POST /flows/filter` | Flow name, id, creation timestamp |
| 2 | Deployment + schedule | `POST /deployments/filter` | Name, version, tags, status, 120s interval |
| 3 | Run history | `POST /flow_runs/filter` | Run names, states, durations, start times |
| 4 | Task-level detail | `POST /task_runs/filter` | Each of the 14 stages, state and duration |
| 5 | Activity logs | `POST /logs/filter` | The per-stage logging from Activity 1.5 |
| 6 | Published artifacts | `POST /artifacts/filter` | The 14 reports each run publishes |

## Status-code verification (Activity 3.3)

Testing only the happy path does not demonstrate that status codes are correct —
an API that returned `200` for everything would pass that test. The collection
therefore includes three deliberate failures:

| Request | Expected | Why |
|---|---|---|
| `GET /health` | `200` | Service reachable and authenticated |
| `POST /flows/filter` | `200` | Valid authenticated query |
| `GET /deployments/{id}` | `200` | Existing resource by path parameter |
| `POST /flows/filter` with bad token | **`401`** | Rejects invalid credentials |
| `GET /deployments/{unknown-uuid}` | **`404`** | Well-formed UUID, no such resource |
| `POST /flow_runs/filter` with a bad body | **`422`** | Rejects a malformed filter |
| `POST /deployments/{id}/create_flow_run` | `201` | A new run is created |

## Running the tests

**Postman** — import both files from this folder:

1. `prefect-api.postman_collection.json` — the 12 requests
2. `prefect-api.postman_environment.json` — select it, put your workspace URL in
   `base_url` and your key in `prefect_api_key` (both ship as placeholders)

Each request carries test scripts asserting the status code and response time.
Use **Runner** to execute all 12 at once and screenshot the pass summary.

**Command line** — the same checks, with a verification table
(`--trigger` adds the 201 case):

```bash
python -m src.api_demo
```

## Screenshots needed for the write-up

1. Postman Runner summary — all 12 requests, tests passing
2. `03 Deployments` response, showing the `interval: 120` schedule
3. `04 Flow run history` response, showing several `COMPLETED` runs
4. `07 Artifacts` response, showing the published reports
5. `09 FAILURE` — the 401 response with its status badge visible
6. `10 FAILURE` — the 404 response with its status badge visible
7. `11 FAILURE` — the 422 response
8. `12 Start a flow run` — the 201 response
