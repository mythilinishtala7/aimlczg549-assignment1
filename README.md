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
| 1.5 DataOps (schedule + logging + dashboard) | `flows/pipeline.py`, `prefect.yaml` |
| 3.1–3.3 API access | `src/api_demo.py`, `docs/api/` |

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env     # then fill in your Prefect Cloud credentials
```

## Layout

```
src/        pipeline stages as plain, testable Python
flows/      Prefect @flow / @task wrappers around src/
data/       raw/ downloads, processed/ outputs (both gitignored)
outputs/    figures/ and reports/ produced by each run (gitignored)
docs/       write-up material and API screenshots
```
