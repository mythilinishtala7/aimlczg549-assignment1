"""Shared chart styling.

Palette and rules follow the validated reference instance: categorical hues are
assigned in fixed slot order (never cycled), magnitude uses a single blue hue,
and correlations use a diverging blue<->red ramp with a neutral gray midpoint.

The 5-slot categorical set passes the lightness, chroma, CVD-separation and
normal-vision checks in light mode, with a contrast warning that obliges
visible direct labels - which every categorical chart here carries.
"""
from __future__ import annotations

import matplotlib

matplotlib.use("Agg")  # headless: required for scheduled/unattended runs

import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap

SURFACE = "#fcfcfb"
TEXT_PRIMARY = "#0b0b0b"
TEXT_SECONDARY = "#52514e"
GRID = "#e4e3df"

# Categorical slots, fixed order
CATEGORICAL = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4"]

# Single hue for magnitude (counts, importances)
SEQUENTIAL_SOLID = "#2a78d6"

# Sequential ramp, light -> dark
SEQUENTIAL = LinearSegmentedColormap.from_list(
    "seq_blue",
    ["#cde2fb", "#9ec5f4", "#6da7ec", "#3987e5", "#256abf", "#184f95", "#0d366b"],
)

# Diverging: two poles + neutral gray midpoint (never a hue at the midpoint)
DIVERGING = LinearSegmentedColormap.from_list(
    "div_blue_red",
    ["#104281", "#256abf", "#86b6ef", "#f0efec", "#ed8a89", "#e34948", "#8f2423"],
)


def apply_style() -> None:
    """Recessive grid and axes, thin marks, text in ink rather than series color."""
    plt.rcParams.update({
        "figure.facecolor": SURFACE,
        "axes.facecolor": SURFACE,
        "savefig.facecolor": SURFACE,
        "axes.edgecolor": GRID,
        "axes.linewidth": 0.8,
        "axes.grid": True,
        "axes.axisbelow": True,
        "grid.color": GRID,
        "grid.linewidth": 0.7,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "text.color": TEXT_PRIMARY,
        "axes.labelcolor": TEXT_SECONDARY,
        "xtick.color": TEXT_SECONDARY,
        "ytick.color": TEXT_SECONDARY,
        "axes.titlecolor": TEXT_PRIMARY,
        "axes.titlesize": 12,
        "axes.titleweight": "bold",
        "axes.titlelocation": "left",
        "axes.titlepad": 10,
        "font.size": 9.5,
        "figure.dpi": 130,
        "savefig.dpi": 130,
        "savefig.bbox": "tight",
        "legend.frameon": False,
    })
