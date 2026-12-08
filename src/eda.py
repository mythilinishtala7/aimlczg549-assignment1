"""Activity 1.4 - Exploratory Data Analysis.

Analysis functions live here; the charts live in src/plots.py. As with
preprocessing, each rubric item is a separate function so the Prefect flow can
wrap it as its own task:

    correlation_matrix      - correlation coefficients (numeric <-> numeric)
    categorical_association - correlations involving categorical features
    bin_feature             - binning
    encode_features         - encoding
    feature_importance      - assessing feature importance
"""
from __future__ import annotations

import logging

import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestRegressor
from sklearn.metrics import mean_absolute_error, r2_score
from sklearn.model_selection import train_test_split

from src.config import (
    HIGH_CARD_CATEGORICAL,
    LOW_CARD_CATEGORICAL,
    NOT_KNOWN_AT_CREATION,
    NUMERIC_FEATURES,
    TARGET,
)

log = logging.getLogger(__name__)


# --- Correlation coefficients -------------------------------------------
def correlation_matrix(df: pd.DataFrame, method: str = "pearson") -> pd.DataFrame:
    """Pairwise correlation between all numeric columns."""
    corr = df.select_dtypes(include="number").corr(method=method).round(4)

    # Surface the strongest relationships rather than dumping the whole grid.
    pairs = (
        corr.where(np.triu(np.ones(corr.shape), k=1).astype(bool))
        .stack()
        .sort_values(key=abs, ascending=False)
    )
    log.info("%s correlation over %d numeric columns; strongest pairs:",
             method.title(), len(corr))
    for (a, b), value in pairs.head(5).items():
        log.info("  %-28s <-> %-28s r = %+.4f", a, b, value)

    target_corr = corr[TARGET].drop(TARGET).sort_values(key=abs, ascending=False)
    log.info("Correlation with target '%s':", TARGET)
    for col, value in target_corr.items():
        log.info("  %-32s r = %+.4f", col, value)
    return corr


def _cramers_v(a: pd.Series, b: pd.Series) -> float:
    """Cramer's V: association between two categorical variables, 0..1.

    Uses the bias-corrected form, which matters here because `neighbourhood`
    has 221 levels and the uncorrected statistic inflates with cardinality.
    """
    from scipy.stats import chi2_contingency

    table = pd.crosstab(a, b)
    if table.shape[0] < 2 or table.shape[1] < 2:
        return float("nan")

    chi2 = chi2_contingency(table)[0]
    n = table.to_numpy().sum()
    phi2 = chi2 / n
    r, k = table.shape

    phi2corr = max(0.0, phi2 - ((k - 1) * (r - 1)) / (n - 1))
    rcorr = r - ((r - 1) ** 2) / (n - 1)
    kcorr = k - ((k - 1) ** 2) / (n - 1)
    denom = min(kcorr - 1, rcorr - 1)
    return float(np.sqrt(phi2corr / denom)) if denom > 0 else float("nan")


def _correlation_ratio(categories: pd.Series, values: pd.Series) -> float:
    """Correlation ratio (eta): how much of a numeric variance a category explains."""
    grand_mean = values.mean()
    numerator = sum(
        len(group) * (group.mean() - grand_mean) ** 2
        for _, group in values.groupby(categories, observed=True)
    )
    denominator = ((values - grand_mean) ** 2).sum()
    return float(np.sqrt(numerator / denominator)) if denominator else float("nan")


def categorical_association(df: pd.DataFrame) -> pd.DataFrame:
    """Associations involving categorical features.

    Pearson's r is undefined for categories, so two different statistics are
    used: Cramer's V between two categoricals, and the correlation ratio eta
    between a categorical and a numeric column.
    """
    cat_cols = [c for c in LOW_CARD_CATEGORICAL + HIGH_CARD_CATEGORICAL
                if c in df.columns]
    rows = []

    for i, a in enumerate(cat_cols):
        for b in cat_cols[i + 1:]:
            rows.append({"feature_a": a, "feature_b": b, "statistic": "cramers_v",
                         "value": round(_cramers_v(df[a], df[b]), 4)})

    numeric_cols = [c for c in [TARGET, *NUMERIC_FEATURES] if c in df.columns]
    for cat in cat_cols:
        for num in numeric_cols:
            rows.append({"feature_a": cat, "feature_b": num,
                         "statistic": "correlation_ratio_eta",
                         "value": round(_correlation_ratio(df[cat], df[num]), 4)})

    report = pd.DataFrame(rows).sort_values("value", ascending=False, ignore_index=True)
    log.info("Computed %d categorical associations; strongest:", len(report))
    for row in report.head(6).itertuples():
        log.info("  %-22s <-> %-28s %-22s %.4f",
                 row.feature_a, row.feature_b, row.statistic, row.value)
    return report


# --- Binning -------------------------------------------------------------
def bin_feature(
    df: pd.DataFrame, column: str = TARGET, bins: int = 4
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Quantile-bin a numeric column into labelled bands.

    Quantile bins rather than equal-width: price is so right-skewed that
    equal-width bins would put ~99% of listings in the first bucket.
    """
    df = df.copy()
    labels = ["Budget", "Mid-range", "Upper-mid", "Premium"][:bins]
    new_col = f"{column}_band"

    df[new_col], edges = pd.qcut(df[column], q=bins, labels=labels, retbins=True)

    counts = df[new_col].value_counts().sort_index()
    report = pd.DataFrame({
        "band": counts.index.astype(str),
        "lower_edge": edges[:-1].round(2),
        "upper_edge": edges[1:].round(2),
        "count": counts.to_numpy(),
        "pct": (counts.to_numpy() / len(df) * 100).round(2),
    })

    log.info("Binned '%s' into %d quantile bands:", column, bins)
    for row in report.itertuples():
        log.info("  %-12s $%8.2f - $%8.2f  n=%6d (%5.2f%%)",
                 row.band, row.lower_edge, row.upper_edge, row.count, row.pct)
    return df, report


# --- Encoding ------------------------------------------------------------
def encode_features(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Encode categoricals, choosing the scheme by cardinality.

    One-hot for the low-cardinality columns; frequency encoding for
    `neighbourhood`, whose 221 levels would otherwise add 221 sparse columns.
    """
    df = df.copy()
    rows = []

    for col in (c for c in LOW_CARD_CATEGORICAL if c in df.columns):
        levels = df[col].nunique()
        dummies = pd.get_dummies(df[col], prefix=col, drop_first=True, dtype=int)
        df = pd.concat([df.drop(columns=[col]), dummies], axis=1)
        rows.append({"column": col, "scheme": "one-hot", "levels": levels,
                     "columns_created": dummies.shape[1]})
        log.info("One-hot encoded '%s': %d levels -> %d columns (first dropped)",
                 col, levels, dummies.shape[1])

    for col in (c for c in HIGH_CARD_CATEGORICAL if c in df.columns):
        levels = df[col].nunique()
        freq = df[col].map(df[col].value_counts(normalize=True))
        df[f"{col}_freq"] = freq.astype(float)
        df = df.drop(columns=[col])
        rows.append({"column": col, "scheme": "frequency", "levels": levels,
                     "columns_created": 1})
        log.info("Frequency encoded '%s': %d levels -> 1 column "
                 "(one-hot would have added %d)", col, levels, levels - 1)

    log.info("Encoding complete: feature matrix is now %d columns", df.shape[1])
    return df, pd.DataFrame(rows)


# --- Feature importance --------------------------------------------------
LOCATION_COLUMNS = ("latitude", "longitude", "neighbourhood")


def _feature_group(column: str) -> str:
    """Map an encoded column back to the listing attribute it came from."""
    if column.startswith(LOCATION_COLUMNS):
        return "location"
    if column.startswith("room_type"):
        return "room_type"
    return column


def feature_importance(
    df: pd.DataFrame, target: str = TARGET, n_estimators: int = 60,
    n_repeats: int = 5,
) -> tuple[pd.DataFrame, dict]:
    """Rank listing attributes by how much a price model depends on them.

    The model predicts log price, so a few very expensive listings do not
    dominate the fit, and is judged on a 20% test split it never saw.

    Two measures are reported per attribute, with its encoded columns taken
    together:
      importance          - drop in test R^2 when the attribute is shuffled
      impurity_importance - the random forest's built-in score (training data)

    Trees are scale-invariant, so this runs on the un-normalised frame.
    """
    features = df.select_dtypes(include="number").drop(
        columns=[target, *NOT_KNOWN_AT_CREATION], errors="ignore"
    )
    y = np.log1p(df[target])
    X_train, X_test, y_train, y_test = train_test_split(
        features, y, test_size=0.2, random_state=42
    )

    model = RandomForestRegressor(
        n_estimators=n_estimators,
        max_depth=16,
        min_samples_leaf=5,
        random_state=42,
        n_jobs=-1,
    )
    model.fit(X_train, y_train)

    predicted = model.predict(X_test)
    test_r2 = float(r2_score(y_test, predicted))
    price = np.expm1(y_test)
    metrics = {
        "train_r2": round(float(model.score(X_train, y_train)), 4),
        "test_r2": round(test_r2, 4),
        "test_mae_usd": round(float(mean_absolute_error(price, np.expm1(predicted))), 2),
        "baseline_mae_usd": round(float(mean_absolute_error(
            price, np.full(len(price), np.expm1(y_train).median()))), 2),
    }

    groups: dict[str, list[str]] = {}
    for column in features.columns:
        groups.setdefault(_feature_group(column), []).append(column)

    rng = np.random.default_rng(42)
    impurity = pd.Series(model.feature_importances_, index=features.columns)
    rows = []
    for name, columns in groups.items():
        drops = []
        for _ in range(n_repeats):
            shuffled = X_test.copy()
            order = rng.permutation(len(shuffled))
            shuffled[columns] = shuffled[columns].to_numpy()[order]
            drops.append(test_r2 - r2_score(y_test, model.predict(shuffled)))
        rows.append({
            "feature": name,
            "importance": round(float(np.mean(drops)), 5),
            "impurity_importance": round(float(impurity[columns].sum()), 5),
        })
    report = pd.DataFrame(rows).sort_values(
        "importance", ascending=False, ignore_index=True
    )

    log.info("Price model on log price: train R^2 = %.4f, test R^2 = %.4f, "
             "test error $%.2f (always guessing the median: $%.2f)",
             metrics["train_r2"], metrics["test_r2"],
             metrics["test_mae_usd"], metrics["baseline_mae_usd"])
    for row in report.itertuples():
        log.info("  %-24s permutation %.5f   impurity %.5f",
                 row.feature, row.importance, row.impurity_importance)
    return report, metrics
