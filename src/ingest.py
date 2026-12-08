"""Activity 1.2 - Data ingestion from Kaggle.

Pulls the NYC Airbnb Open Data dataset from Kaggle (the public repository named
in the assignment brief) and loads it into a DataFrame. Caches the download so
that a flow running every 2 minutes does not re-pull on every run.

Credentials are optional for this public dataset (see .env.example).
"""
from __future__ import annotations

import logging
import os
import shutil
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

from src.config import (
    CACHE_TTL_MINUTES,
    KAGGLE_CSV_NAME,
    KAGGLE_DATASET,
    PROJECT_ROOT,
    RAW_FILE,
)

log = logging.getLogger(__name__)


def _load_credentials() -> None:
    """Read optional Kaggle credentials from .env into the environment.

    kagglehub resolves credentials from os.environ at call time, so this must
    run before any kagglehub call. This dataset is public, so a missing token
    is not an error: kagglehub downloads it anonymously.
    """
    load_dotenv(PROJECT_ROOT / ".env")

    if os.getenv("KAGGLE_API_TOKEN"):
        log.info("Authenticating to Kaggle with KAGGLE_API_TOKEN")
    elif os.getenv("KAGGLE_USERNAME") and os.getenv("KAGGLE_KEY"):
        log.info("Authenticating to Kaggle with KAGGLE_USERNAME / KAGGLE_KEY")
    else:
        log.info("No Kaggle credentials set - downloading the public dataset anonymously")


def _cache_is_fresh(path: Path, ttl_minutes: int) -> bool:
    """True if `path` exists, is non-empty and younger than the TTL."""
    if not path.exists() or path.stat().st_size == 0:
        return False
    age = datetime.now(timezone.utc) - datetime.fromtimestamp(
        path.stat().st_mtime, tz=timezone.utc
    )
    return age < timedelta(minutes=ttl_minutes)


def download_dataset(
    dataset: str = KAGGLE_DATASET,
    dest: Path = RAW_FILE,
    ttl_minutes: int = CACHE_TTL_MINUTES,
    force: bool = False,
) -> Path:
    """Download the dataset from Kaggle, reusing a fresh cached copy if present."""
    if not force and _cache_is_fresh(dest, ttl_minutes):
        age_min = (time.time() - dest.stat().st_mtime) / 60
        log.info(
            "Using cached dataset at %s (age %.1f min, %.2f MB) - skipping Kaggle pull",
            dest, age_min, dest.stat().st_size / 1e6,
        )
        return dest

    _load_credentials()
    import kagglehub  # imported late, so .env is loaded first

    log.info("Pulling '%s' from Kaggle", dataset)
    started = time.perf_counter()

    # kagglehub downloads the whole dataset into its own cache directory and
    # returns that path; we copy the one CSV we need into data/raw/ so the rest
    # of the pipeline has a stable, predictable location to read from.
    try:
        download_dir = Path(kagglehub.dataset_download(dataset))
    except Exception as exc:
        # A scheduled run should not die just because Kaggle is briefly
        # unreachable. If we still hold any previous copy, use it and say so
        # loudly rather than failing the flow.
        if dest.exists() and dest.stat().st_size > 0:
            age_min = (time.time() - dest.stat().st_mtime) / 60
            log.warning(
                "Kaggle pull failed (%s: %s) - falling back to STALE cache at "
                "%s (age %.1f min). Data may be out of date.",
                type(exc).__name__, exc, dest, age_min,
            )
            return dest
        raise

    source = download_dir / KAGGLE_CSV_NAME
    if not source.exists():
        candidates = sorted(download_dir.rglob("*.csv"))
        if not candidates:
            raise FileNotFoundError(
                f"No CSV found in the Kaggle download at {download_dir}"
            )
        source = candidates[0]
        log.warning(
            "Expected %s but found %s - using that instead",
            KAGGLE_CSV_NAME, source.name,
        )

    shutil.copyfile(source, dest)
    log.info(
        "Pulled %.2f MB from Kaggle in %.2fs -> %s",
        dest.stat().st_size / 1e6, time.perf_counter() - started, dest,
    )
    return dest


def load_dataset(path: Path | None = None, force_download: bool = False) -> pd.DataFrame:
    """Ingest the dataset and return it as a DataFrame.

    Single entry point for Activity 1.2; everything downstream receives this.
    """
    path = path or download_dataset(force=force_download)

    df = pd.read_csv(path)
    log.info(
        "Ingested %s: %d rows x %d columns (%.2f MB in memory)",
        path.name, len(df), df.shape[1], df.memory_usage(deep=True).sum() / 1e6,
    )
    log.info("Columns: %s", ", ".join(df.columns))
    return df


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(message)s"
    )
    frame = load_dataset(force_download=True)
    print(frame.head())
