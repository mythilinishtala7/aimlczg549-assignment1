"""Activity 1.5 - DataOps: the orchestrated pipeline.

Wraps the preprocessing (1.3) and EDA (1.4) stages as Prefect tasks and chains
them into a single flow. Each stage is its own task so the Prefect Cloud
dashboard renders one node per rubric activity, with its own logs, duration and
state.

Reports are published as Prefect artifacts, so the output of every run is
visible in the dashboard rather than only on the machine that ran it.

Run locally:        python -m flows.pipeline
Deploy on schedule: python -m flows.deploy
"""
from __future__ import annotations

import logging
import os
from pathlib import Path

from dotenv import load_dotenv

# Must happen before prefect is imported: Prefect reads its settings from the
# environment at import time, including the API URL/key that point this process
# at Prefect Cloud.
PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

# Prefect reads .env itself (pydantic-settings), so an empty PREFECT_API_KEY
# alongside a Cloud PREFECT_API_URL produces a bare 401 on the first API call
# with no hint as to why. Fail loudly here instead.
if os.getenv("PREFECT_API_URL", "").startswith("https://api.prefect.cloud") \
        and not os.getenv("PREFECT_API_KEY"):
    raise RuntimeError(
        "PREFECT_API_URL points at Prefect Cloud but PREFECT_API_KEY is empty. "
        "Add the key to .env (Prefect Cloud -> Settings -> API Keys), or clear "
        "PREFECT_API_URL to run against a local backend."
    )

# Route our src.* module loggers into the Prefect run logs, so the detailed
# per-stage logging written in src/ shows up in the cloud dashboard without
# those modules having to import Prefect.
os.environ.setdefault("PREFECT_LOGGING_EXTRA_LOGGERS", "src")
# Without an explicit level these loggers inherit WARNING, and every INFO
# detail is dropped before it reaches the dashboard.
logging.getLogger("src").setLevel(logging.INFO)

import pandas as pd  # noqa: E402
from prefect import flow, get_run_logger, task  # noqa: E402
from prefect.artifacts import create_markdown_artifact, create_table_artifact  # noqa: E402

from src import eda, plots  # noqa: E402
from src import preprocess as pp  # noqa: E402
from src.config import FIGURES, TARGET  # noqa: E402
from src.ingest import load_dataset  # noqa: E402


def _publish_table(df: pd.DataFrame, key: str, description: str) -> None:
    """Publish a DataFrame to the dashboard as a table artifact.

    Prefect requires JSON-safe values, so everything is coerced to str/float
    first - numpy scalars and Timestamps would otherwise fail to serialise.
    """
    safe = df.reset_index() if df.index.name or not df.index.equals(
        pd.RangeIndex(len(df))
    ) else df.copy()
    records = [
        {str(k): (None if pd.isna(v) else (float(v) if isinstance(v, (int, float))
                                           else str(v)))
         for k, v in row.items()}
        for row in safe.to_dict(orient="records")
    ]
    create_table_artifact(key=key, table=records, description=description)


# --- Activity 1.2 --------------------------------------------------------
@task(name="1.2 Ingest data from Kaggle", retries=2, retry_delay_seconds=10)
def ingest() -> pd.DataFrame:
    logger = get_run_logger()
    df = load_dataset()
    logger.info("Ingested %d rows x %d columns from Kaggle", len(df), df.shape[1])
    return df


# --- Activity 1.3 --------------------------------------------------------
@task(name="1.3a Summary statistics")
def summary_statistics(df: pd.DataFrame) -> pd.DataFrame:
    stats = pp.summary_statistics(df)
    _publish_table(stats, "summary-statistics",
                   "Descriptive statistics for every numeric column")
    return stats


@task(name="1.3b Check missing values")
def check_missing(df: pd.DataFrame) -> pd.DataFrame:
    report = pp.missing_value_report(df)
    _publish_table(report, "missing-values",
                   "Null count and percentage per column, before imputation")
    return report


@task(name="1.3c Clean data")
def clean(df: pd.DataFrame) -> pd.DataFrame:
    cleaned, notes = pp.clean(df)
    _publish_table(notes, "cleaning-actions",
                   "Columns dropped and rows removed before analysis")
    return cleaned


@task(name="1.3d Impute numeric columns")
def impute(df: pd.DataFrame) -> pd.DataFrame:
    imputed, report = pp.impute_numeric(df)
    if not report.empty:
        _publish_table(report, "imputation",
                       "Missing numeric values filled, with the fill value used")
    return imputed


@task(name="1.3e Report data types")
def report_dtypes(df: pd.DataFrame) -> pd.DataFrame:
    report = pp.dtype_report(df)
    _publish_table(report, "data-types",
                   "Dtype, distinct-value count and a sample value per column")
    return report


@task(name="1.3f Normalize numeric features")
def normalize(df: pd.DataFrame) -> pd.DataFrame:
    _, report = pp.normalize(df)
    _publish_table(report, "normalization",
                   "StandardScaler: original mean/scale vs scaled mean/std")
    return report


# --- Activity 1.4 --------------------------------------------------------
@task(name="1.4a Correlation coefficients")
def correlations(df: pd.DataFrame) -> pd.DataFrame:
    corr = eda.correlation_matrix(df)
    _publish_table(corr, "correlation-matrix",
                   "Pearson correlation between numeric features")
    return corr


@task(name="1.4b Categorical associations")
def categorical_associations(df: pd.DataFrame) -> pd.DataFrame:
    report = eda.categorical_association(df)
    _publish_table(report.head(25), "categorical-associations",
                   "Cramer's V (categorical pairs) and correlation ratio eta "
                   "(categorical vs numeric)")
    return report


@task(name="1.4c Bin target into price bands")
def bin_target(df: pd.DataFrame) -> pd.DataFrame:
    _, report = eda.bin_feature(df)
    _publish_table(report, "price-bands",
                   f"Quantile binning of '{TARGET}' into four bands")
    return report


@task(name="1.4d Encode categorical features")
def encode(df: pd.DataFrame) -> pd.DataFrame:
    encoded, report = eda.encode_features(df)
    _publish_table(report, "encoding",
                   "One-hot for low-cardinality columns, frequency for high")
    return encoded


@task(name="1.4e Rank feature importance")
def importance(encoded: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    report, metrics = eda.feature_importance(encoded)
    _publish_table(report, "feature-importance",
                   "Permutation importance on unseen listings, with impurity "
                   "importance for comparison")
    _publish_table(pd.DataFrame([metrics]), "model-evaluation",
                   "Price model scores on training and test data")
    return report, metrics


@task(name="1.4f Render visualisations")
def visualise(df: pd.DataFrame, corr: pd.DataFrame,
              imp: pd.DataFrame) -> list[str]:
    logger = get_run_logger()
    paths = [
        plots.plot_price_distribution(df),
        plots.plot_category_counts(df, "room_type",
                                   "Entire homes dominate the NYC market",
                                   "u2_room_type_counts"),
        plots.plot_category_counts(df, "neighbourhood_group",
                                   "Listings by borough", "u3_borough_counts"),
        plots.plot_availability_distribution(df),
        plots.plot_price_by_category(df, "room_type", "Price by room type",
                                     "b1_price_by_room_type"),
        plots.plot_price_by_category(df, "neighbourhood_group",
                                     "Price by borough", "b2_price_by_borough"),
        plots.plot_correlation_heatmap(corr),
        plots.plot_feature_importance(imp),
        plots.plot_geographic_price(df),
    ]
    logger.info("Rendered %d figures into %s", len(paths), FIGURES)

    listing = "\n".join(
        f"| {i} | `{p.name}` | {p.stat().st_size / 1024:.0f} KB |"
        for i, p in enumerate(paths, start=1)
    )
    create_markdown_artifact(
        key="visualisations",
        markdown=(
            f"### {len(paths)} figures rendered\n\n"
            f"Univariate (4) and bivariate (5), written to `outputs/figures/`.\n\n"
            "| # | File | Size |\n|---|---|---|\n" + listing
        ),
        description="Charts produced by this run",
    )
    return [str(p) for p in paths]


# --- Run summary ---------------------------------------------------------
@task(name="Publish run summary")
def publish_summary(rows: int, cols: int, missing: pd.DataFrame,
                    imp: pd.DataFrame, metrics: dict,
                    figures: list[str]) -> None:
    top = imp.head(3)
    bullets = "\n".join(
        f"- **{r.feature}** — {r.importance:.3f}" for r in top.itertuples()
    )
    total_missing = int(missing.missing_count.sum())

    create_markdown_artifact(
        key="run-summary",
        markdown=(
            "## Airbnb pricing pipeline — run summary\n\n"
            f"- Rows analysed: **{rows:,}**\n"
            f"- Columns after cleaning: **{cols}**\n"
            f"- Missing values found before imputation: **{total_missing:,}**\n"
            f"- Figures rendered: **{len(figures)}**\n\n"
            "### Top price drivers\n\n" + bullets
            + "\n\n### Price model on unseen listings\n\n"
            f"- Test R² (log price): **{metrics['test_r2']:.2f}**\n"
            f"- Typical error: **${metrics['test_mae_usd']:.0f}** "
            f"(guessing the median: ${metrics['baseline_mae_usd']:.0f})\n"
        ),
        description="Headline numbers for this run",
    )


# --- The flow ------------------------------------------------------------
@flow(name="airbnb-pricing-pipeline", log_prints=True)
def airbnb_pricing_pipeline() -> None:
    """Ingest -> preprocess (1.3) -> EDA (1.4), with every stage logged."""
    logger = get_run_logger()
    logger.info("Starting Airbnb pricing pipeline")

    raw = ingest()

    # Profiling tasks read the raw frame, so the missing-value report reflects
    # the data as it actually arrived.
    stats = summary_statistics(raw)
    missing = check_missing(raw)

    cleaned = clean(raw)
    imputed = impute(cleaned)
    dtypes = report_dtypes(imputed)
    normalize(imputed)

    corr = correlations(imputed)
    categorical_associations(imputed)
    bin_target(imputed)
    encoded = encode(imputed)
    imp, metrics = importance(encoded)

    figures = visualise(imputed, corr, imp)

    publish_summary(len(imputed), imputed.shape[1], missing, imp, metrics, figures)
    logger.info("Pipeline complete: %d rows, %d figures",
                len(imputed), len(figures))


if __name__ == "__main__":
    airbnb_pricing_pipeline()
