"""Activity 1.3 - Data pre-processing.

Each rubric item is its own function so the Prefect flow can wrap them as
separate tasks and the dashboard shows one node per activity:

    1. summary_statistics  - displaying summary statistics
    2. missing_value_report - checking for missing values
    3. impute_numeric      - imputing missing data for numeric columns
    4. dtype_report        - displaying data types
    5. normalize           - normalizing data

Every function returns a tidy DataFrame report alongside its result, so the
flow can publish it to the dashboard as a Prefect artifact.
"""
from __future__ import annotations

import logging

import pandas as pd
from sklearn.preprocessing import StandardScaler

from src.config import DROP_COLUMNS, NUMERIC_FEATURES, TARGET

log = logging.getLogger(__name__)


# --- 1. Summary statistics ----------------------------------------------
def summary_statistics(df: pd.DataFrame) -> pd.DataFrame:
    """Descriptive statistics for every numeric column."""
    stats = df.describe().T
    stats["skew"] = df[stats.index].skew()
    stats = stats.round(3)

    log.info("Summary statistics for %d numeric columns:", len(stats))
    for col, row in stats.iterrows():
        log.info(
            "  %-32s mean=%-12.3f std=%-12.3f min=%-10.2f max=%-10.2f",
            col, row["mean"], row["std"], row["min"], row["max"],
        )
    return stats


# --- 2. Missing values ---------------------------------------------------
def missing_value_report(df: pd.DataFrame) -> pd.DataFrame:
    """Per-column null counts and percentages, worst first."""
    counts = df.isna().sum()
    report = pd.DataFrame({
        "missing_count": counts,
        "missing_pct": (counts / len(df) * 100).round(2),
        "dtype": df.dtypes.astype(str),
    }).sort_values("missing_count", ascending=False)

    affected = report[report.missing_count > 0]
    if affected.empty:
        log.info("No missing values found across %d columns", df.shape[1])
    else:
        log.warning("Missing values found in %d of %d columns:",
                    len(affected), df.shape[1])
        for col, row in affected.iterrows():
            log.warning("  %-32s %6d missing (%5.2f%%)",
                        col, row["missing_count"], row["missing_pct"])
    return report


# --- 3. Imputation -------------------------------------------------------
def impute_numeric(
    df: pd.DataFrame, strategy: str = "median"
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Fill missing numeric values and report exactly what was filled.

    Median is the default because the numeric columns here are heavily
    right-skewed (price, minimum_nights, reviews_per_month), where the mean
    would be dragged upward by outliers.

    The exception is `reviews_per_month` for a listing with no reviews at all:
    its true value is 0, so the median would invent review activity.
    """
    df = df.copy()
    numeric_cols = df.select_dtypes(include="number").columns
    rows = []

    if {"reviews_per_month", "number_of_reviews"} <= set(df.columns):
        never = df["reviews_per_month"].isna() & (df["number_of_reviews"] == 0)
        if never.any():
            df.loc[never, "reviews_per_month"] = 0.0
            rows.append({
                "column": "reviews_per_month",
                "values_imputed": int(never.sum()),
                "pct_of_rows": round(never.sum() / len(df) * 100, 2),
                "strategy": "zero (never reviewed)",
                "fill_value": 0.0,
            })
            log.info("Set 'reviews_per_month' to 0 for %d never-reviewed listings",
                     int(never.sum()))

    for col in numeric_cols:
        n_missing = int(df[col].isna().sum())
        if n_missing == 0:
            continue
        fill = df[col].median() if strategy == "median" else df[col].mean()
        df[col] = df[col].fillna(fill)
        rows.append({
            "column": col,
            "values_imputed": n_missing,
            "pct_of_rows": round(n_missing / len(df) * 100, 2),
            "strategy": strategy,
            "fill_value": round(float(fill), 4),
        })
        log.info("Imputed %d missing values in '%s' with %s = %.4f",
                 n_missing, col, strategy, fill)

    report = pd.DataFrame(rows)
    if report.empty:
        log.info("Imputation: nothing to do, no numeric nulls present")
    else:
        log.info("Imputation complete: %d values filled across %d columns",
                 int(report.values_imputed.sum()), len(report))

    remaining = int(df[numeric_cols].isna().sum().sum())
    if remaining:
        raise ValueError(f"{remaining} numeric nulls survived imputation")
    return df, report


# --- 4. Data types -------------------------------------------------------
def dtype_report(df: pd.DataFrame) -> pd.DataFrame:
    """Dtype, distinct-value count and a sample value for each column."""
    report = pd.DataFrame({
        "dtype": df.dtypes.astype(str),
        "non_null": df.notna().sum(),
        "unique": df.nunique(),
        "sample_value": [df[c].dropna().iloc[0] if df[c].notna().any() else None
                         for c in df.columns],
    })
    log.info("Data types across %d columns:", len(report))
    for col, row in report.iterrows():
        log.info("  %-32s %-10s unique=%-6d", col, row["dtype"], row["unique"])
    return report


# --- Cleaning (prerequisite for sane normalisation) ----------------------
def clean(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Drop identifier/free-text columns and rows that cannot be modelled.

    A listing with price = 0 is not a real nightly rate; keeping those rows
    would bias every price statistic downstream.
    """
    before = len(df)
    notes = []

    present = [c for c in DROP_COLUMNS if c in df.columns]
    df = df.drop(columns=present)
    notes.append({"action": "dropped identifier/text columns",
                  "detail": ", ".join(present), "rows_affected": 0})
    log.info("Dropped %d non-predictive columns: %s", len(present), ", ".join(present))

    zero_price = int((df[TARGET] == 0).sum())
    if zero_price:
        df = df[df[TARGET] > 0]
        notes.append({"action": "removed zero-price listings",
                      "detail": f"{TARGET} == 0", "rows_affected": zero_price})
        log.warning("Removed %d listings priced at 0 (not valid nightly rates)",
                    zero_price)

    log.info("Cleaning complete: %d rows -> %d rows, %d columns remain",
             before, len(df), df.shape[1])
    return df, pd.DataFrame(notes)


# --- 5. Normalisation ----------------------------------------------------
def normalize(
    df: pd.DataFrame, columns: list[str] | None = None
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Standardise numeric features to zero mean and unit variance.

    The target is deliberately left on its original scale so that prices stay
    interpretable in the EDA charts.
    """
    columns = [c for c in (columns or NUMERIC_FEATURES) if c in df.columns]
    df = df.copy()

    scaler = StandardScaler()
    df[columns] = scaler.fit_transform(df[columns])

    report = pd.DataFrame({
        "column": columns,
        "original_mean": scaler.mean_.round(4),
        "original_scale": scaler.scale_.round(4),
        "scaled_mean": df[columns].mean().to_numpy().round(6),
        "scaled_std": df[columns].std().to_numpy().round(4),
    })
    log.info("Normalised %d numeric features with StandardScaler "
             "(target '%s' left unscaled)", len(columns), TARGET)
    for row in report.itertuples():
        log.info("  %-32s mean %10.3f -> %.6f", row.column,
                 row.original_mean, row.scaled_mean)
    return df, report
