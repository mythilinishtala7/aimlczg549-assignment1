"""Activity 1.2 - Data ingestion.

Downloads the NYC Airbnb listings dataset from a public URL and loads it into a
DataFrame. Caches the download so that a flow running every 2 minutes does not
re-fetch 7 MB on every single run.
"""
from __future__ import annotations

import logging
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pandas as pd

from src.config import CACHE_TTL_MINUTES, DATASET_URL, RAW_FILE

log = logging.getLogger(__name__)


def _cache_is_fresh(path: Path, ttl_minutes: int) -> bool:
    """True if `path` exists, is non-empty and younger than the TTL."""
    if not path.exists() or path.stat().st_size == 0:
        return False
    age = datetime.now(timezone.utc) - datetime.fromtimestamp(
        path.stat().st_mtime, tz=timezone.utc
    )
    return age < timedelta(minutes=ttl_minutes)


def download_dataset(
    url: str = DATASET_URL,
    dest: Path = RAW_FILE,
    ttl_minutes: int = CACHE_TTL_MINUTES,
    force: bool = False,
) -> Path:
    """Fetch the raw CSV to `dest`, reusing a fresh cached copy when possible."""
    if not force and _cache_is_fresh(dest, ttl_minutes):
        age_min = (time.time() - dest.stat().st_mtime) / 60
        log.info(
            "Using cached dataset at %s (age %.1f min, %.2f MB) - skipping download",
            dest, age_min, dest.stat().st_size / 1e6,
        )
        return dest

    log.info("Downloading dataset from %s", url)
    started = time.perf_counter()

    # Write to a temp file first so an interrupted download can never leave a
    # truncated CSV behind for the next scheduled run to read.
    tmp = dest.with_suffix(dest.suffix + ".part")
    with httpx.stream("GET", url, timeout=60.0, follow_redirects=True) as response:
        response.raise_for_status()
        with tmp.open("wb") as fh:
            for chunk in response.iter_bytes(chunk_size=65_536):
                fh.write(chunk)
    tmp.replace(dest)

    log.info(
        "Downloaded %.2f MB in %.2fs -> %s",
        dest.stat().st_size / 1e6, time.perf_counter() - started, dest,
    )
    return dest


def load_dataset(path: Path | None = None, force_download: bool = False) -> pd.DataFrame:
    """Ingest the dataset and return it as a DataFrame.

    This is the single entry point for Activity 1.2; everything downstream
    receives the DataFrame this returns.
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
    frame = load_dataset()
    print(frame.head())
