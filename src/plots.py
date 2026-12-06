"""Activity 1.4 - visualisation half: univariate and bivariate charts.

Chart forms follow the data's job: magnitude uses a single blue hue, identity
uses fixed categorical slots, and correlation (which has polarity) uses a
diverging ramp with a neutral midpoint. Every categorical chart carries visible
direct labels, which is required because three of the categorical slots sit
below 3:1 contrast on the light surface.

Figures are written to outputs/figures/ as PNG and the paths returned, so the
Prefect flow can attach them to the run in the cloud dashboard.
"""
from __future__ import annotations

import logging
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from src.config import FIGURES, TARGET
from src.viz_style import (
    CATEGORICAL,
    DIVERGING,
    SEQUENTIAL,
    SEQUENTIAL_SOLID,
    SURFACE,
    TEXT_SECONDARY,
    apply_style,
)

log = logging.getLogger(__name__)


def _save(fig: plt.Figure, name: str) -> Path:
    path = FIGURES / f"{name}.png"
    fig.savefig(path)
    plt.close(fig)
    log.info("Saved figure -> %s", path.name)
    return path


# --- Univariate ----------------------------------------------------------
def plot_price_distribution(df: pd.DataFrame) -> Path:
    """Histogram of nightly price on a log x-axis.

    Log scale because price spans $10 to $10,000; on a linear axis the entire
    distribution collapses into the first bar.
    """
    apply_style()
    fig, ax = plt.subplots(figsize=(7.5, 4))

    prices = df[TARGET][df[TARGET] > 0]
    ax.hist(prices, bins=np.logspace(np.log10(prices.min()), np.log10(prices.max()), 60),
            color=SEQUENTIAL_SOLID, edgecolor="none")
    ax.set_xscale("log")

    median = prices.median()
    ax.axvline(median, color="#8f2423", linewidth=2, linestyle="--")
    ax.annotate(f"median  ${median:,.0f}", xy=(median, ax.get_ylim()[1] * 0.92),
                xytext=(8, 0), textcoords="offset points",
                color="#8f2423", fontsize=9, fontweight="bold")

    ax.set_title("Most listings cluster between $50 and $200 a night")
    ax.set_xlabel("Price per night (USD, log scale)")
    ax.set_ylabel("Listings")
    return _save(fig, "u1_price_distribution")


def plot_category_counts(df: pd.DataFrame, column: str, title: str,
                         name: str) -> Path:
    """Horizontal bar chart of listing counts for one categorical column.

    Counts are magnitude, not identity, so this uses one hue rather than a
    different colour per bar - colour must never encode rank.
    """
    apply_style()
    counts = df[column].value_counts().sort_values()

    fig, ax = plt.subplots(figsize=(7.5, 0.5 * len(counts) + 1.8))
    bars = ax.barh(counts.index.astype(str), counts.to_numpy(),
                   color=SEQUENTIAL_SOLID, height=0.68)

    total = counts.sum()
    for bar, value in zip(bars, counts.to_numpy()):
        ax.annotate(f"{value:,}  ({value / total * 100:.1f}%)",
                    xy=(bar.get_width(), bar.get_y() + bar.get_height() / 2),
                    xytext=(6, 0), textcoords="offset points",
                    va="center", fontsize=9, color=TEXT_SECONDARY)

    ax.set_title(title)
    ax.set_xlabel("Listings")
    ax.set_xlim(0, counts.max() * 1.18)
    ax.grid(axis="y", visible=False)
    return _save(fig, name)


def plot_availability_distribution(df: pd.DataFrame) -> Path:
    """Histogram of days available per year."""
    apply_style()
    fig, ax = plt.subplots(figsize=(7.5, 4))
    ax.hist(df["availability_365"], bins=60, color=SEQUENTIAL_SOLID, edgecolor="none")

    zero = int((df["availability_365"] == 0).sum())
    ax.annotate(f"{zero:,} listings show 0 days available",
                xy=(0, zero), xytext=(30, -18), textcoords="offset points",
                fontsize=9, color=TEXT_SECONDARY,
                arrowprops=dict(arrowstyle="-", color=TEXT_SECONDARY, linewidth=0.8))

    ax.set_title("Availability clusters at both extremes of the year")
    ax.set_xlabel("Days available per year")
    ax.set_ylabel("Listings")
    return _save(fig, "u4_availability_distribution")


# --- Bivariate -----------------------------------------------------------
def plot_price_by_category(df: pd.DataFrame, column: str, title: str,
                           name: str) -> Path:
    """Box plot of price per category, on a log y-axis.

    Categories are identity here, so each box takes a fixed categorical slot in
    order. Median values are printed above each box as the required direct label.
    """
    apply_style()
    groups = [g for _, g in df.groupby(column, observed=True)[TARGET]]
    labels = [str(k) for k, _ in df.groupby(column, observed=True)[TARGET]]

    fig, ax = plt.subplots(figsize=(7.5, 4.4))
    bp = ax.boxplot(groups, tick_labels=labels, patch_artist=True, widths=0.55,
                    showfliers=False,
                    medianprops=dict(color="#0b0b0b", linewidth=1.6),
                    whiskerprops=dict(color="#52514e", linewidth=1),
                    capprops=dict(color="#52514e", linewidth=1))

    for patch, colour in zip(bp["boxes"], CATEGORICAL):
        patch.set_facecolor(colour)
        patch.set_edgecolor("#fcfcfb")   # 2px surface gap between adjacent fills
        patch.set_linewidth(2)

    for i, group in enumerate(groups, start=1):
        ax.annotate(f"${group.median():,.0f}", xy=(i, group.median()),
                    xytext=(0, 9), textcoords="offset points",
                    ha="center", fontsize=9, fontweight="bold")

    ax.set_yscale("log")
    ax.set_title(title)
    ax.set_ylabel("Price per night (USD, log scale)")
    ax.grid(axis="x", visible=False)
    return _save(fig, name)


def plot_correlation_heatmap(corr: pd.DataFrame) -> Path:
    """Heatmap of the numeric correlation matrix.

    Correlation has polarity, so this uses a diverging ramp pinned symmetrically
    at -1..+1 with a neutral gray midpoint - an asymmetric scale would make a
    weak positive correlation read as strongly coloured.
    """
    apply_style()
    fig, ax = plt.subplots(figsize=(7.8, 6.4))

    # Mask the diagonal and upper triangle: the diagonal is always 1.00 and
    # would otherwise own the darkest end of the ramp, and the upper triangle
    # only mirrors the lower one.
    mask = np.triu(np.ones(corr.shape, dtype=bool))
    values = np.ma.masked_where(mask, corr.to_numpy())

    im = ax.imshow(values, cmap=DIVERGING, vmin=-1, vmax=1)
    im.cmap.set_bad(SURFACE)
    ax.set_xticks(range(len(corr)), corr.columns, rotation=45, ha="right")
    ax.set_yticks(range(len(corr)), corr.index)

    for i in range(len(corr)):
        for j in range(i):
            value = corr.iat[i, j]
            ax.annotate(f"{value:.2f}", xy=(j, i), ha="center", va="center",
                        fontsize=8,
                        color="#ffffff" if abs(value) > 0.55 else "#0b0b0b")

    fig.colorbar(im, ax=ax, shrink=0.75, label="Pearson r")
    ax.set_title("Correlation between numeric features")
    ax.grid(visible=False)
    return _save(fig, "b3_correlation_heatmap")


def plot_feature_importance(importance: pd.DataFrame, top_n: int = 12) -> Path:
    """Horizontal bars of model-derived feature importance (magnitude: one hue)."""
    apply_style()
    top = importance.head(top_n).iloc[::-1]

    fig, ax = plt.subplots(figsize=(7.5, 0.42 * len(top) + 1.8))
    bars = ax.barh(top.feature, top.importance, color=SEQUENTIAL_SOLID, height=0.68)

    for bar, value in zip(bars, top.importance):
        ax.annotate(f"{value:.3f}",
                    xy=(bar.get_width(), bar.get_y() + bar.get_height() / 2),
                    xytext=(6, 0), textcoords="offset points",
                    va="center", fontsize=9, color=TEXT_SECONDARY)

    ax.set_title(f"What drives nightly price (top {len(top)} features)")
    ax.set_xlabel("Random forest importance")
    ax.set_xlim(0, top.importance.max() * 1.18)
    ax.grid(axis="y", visible=False)
    return _save(fig, "b4_feature_importance")


def plot_geographic_price(df: pd.DataFrame, sample: int = 15_000) -> Path:
    """Listings plotted by coordinate, shaded by price.

    Price is a continuous magnitude, so this uses the sequential ramp. Colour is
    capped at the 95th percentile because a handful of $10,000 listings would
    otherwise flatten the whole city to the lightest step.
    """
    apply_style()
    plot_df = df.sample(min(sample, len(df)), random_state=42)
    cap = df[TARGET].quantile(0.95)

    fig, ax = plt.subplots(figsize=(7.0, 6.6))
    scatter = ax.scatter(plot_df.longitude, plot_df.latitude,
                         c=plot_df[TARGET].clip(upper=cap), cmap=SEQUENTIAL,
                         s=5, alpha=0.65, linewidths=0, rasterized=True)

    fig.colorbar(scatter, ax=ax, shrink=0.75,
                 label=f"Price/night (USD, capped at ${cap:,.0f})")
    ax.set_title("Price concentrates along the Manhattan corridor")
    ax.set_xlabel("Longitude")
    ax.set_ylabel("Latitude")
    ax.set_aspect("equal", adjustable="datalim")
    return _save(fig, "b5_geographic_price")
