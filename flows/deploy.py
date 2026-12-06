"""Activity 1.5 - schedule the pipeline to run every 2 minutes.

`serve()` registers a deployment in Prefect Cloud with an interval schedule and
then runs a long-lived process that executes the scheduled runs. That keeps the
setup to a single command: no work pool, no worker, no container image, while
still producing a real deployment object in the dashboard - which is also what
Sub-Objective 2 queries over the REST API.

Run it with:

    python -m flows.deploy

Leave it running. A run fires every 2 minutes and appears in the dashboard at
Runs -> Flow Runs, each with its own logs and artifacts. Stop with Ctrl-C.
"""
from __future__ import annotations

from flows.pipeline import airbnb_pricing_pipeline

INTERVAL_SECONDS = 120

if __name__ == "__main__":
    airbnb_pricing_pipeline.serve(
        name="airbnb-pricing-every-2-min",
        interval=INTERVAL_SECONDS,
        tags=["aimlczg549", "assignment-1", "dataops"],
        description=(
            "Ingests NYC Airbnb listings from Kaggle, then runs the full "
            "pre-processing (1.3) and EDA (1.4) pipeline. Every stage logs to "
            "Prefect Cloud and publishes its report as an artifact."
        ),
        version="1.0.0",
    )
