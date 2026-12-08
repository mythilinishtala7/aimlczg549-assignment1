# AIMLCZG549 — API-driven Cloud Native Solutions, Assignment I

A scheduled, cloud-orchestrated data pipeline (preprocessing + EDA) whose execution
can be inspected over HTTP via Prefect Cloud's REST API.

## Mapping to the rubric

| Rubric item | Where it lives |
|---|---|
| 1.1 Business understanding | `docs/business-understanding.md` |
| 1.2 Data ingestion | `src/ingest.py` |
| 1.3 Pre-processing | `src/preprocess.py` |
| 1.4 EDA | `src/eda.py` |
| 1.5 DataOps (schedule + logging + dashboard) | `flows/pipeline.py`, `flows/deploy.py` |
| 3.1–3.3 API access | `src/api_demo.py`, `docs/api/` |

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
prefect cloud login      # connects this machine to your Prefect Cloud workspace
```

Python 3.12 is what this was tested with. No Kaggle token is needed.

## Run

```bash
python -m pytest              # unit tests, no network needed
python -m flows.pipeline      # one pipeline run
python -m flows.deploy        # run every 2 minutes; leave open, Ctrl-C to stop
python -m src.api_demo        # API checks (second terminal)
python -m src.api_demo --trigger   # also start a run (HTTP 201)
```

## Layout

```
src/        pipeline stages as plain, testable Python
flows/      Prefect @flow / @task wrappers around src/
tests/      unit tests
data/raw/   downloaded dataset (gitignored)
outputs/    figures/ produced by each run (gitignored)
docs/       write-up material and the Postman collection
```
