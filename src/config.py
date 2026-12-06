"""Shared paths and constants for the pipeline.

Keeping these in one place means the Prefect flow, the standalone stages and the
API scripts all agree on where things live.
"""
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_RAW = PROJECT_ROOT / "data" / "raw"
DATA_PROCESSED = PROJECT_ROOT / "data" / "processed"
FIGURES = PROJECT_ROOT / "outputs" / "figures"
REPORTS = PROJECT_ROOT / "outputs" / "reports"

for _d in (DATA_RAW, DATA_PROCESSED, FIGURES, REPORTS):
    _d.mkdir(parents=True, exist_ok=True)

# --- Dataset -------------------------------------------------------------
# NYC Airbnb Open Data (AB_NYC_2019): 48,895 listings x 16 columns.
# Served over plain HTTPS with no credentials, which is what lets the
# scheduled flow run unattended.
DATASET_URL = (
    "https://raw.githubusercontent.com/pjournal/boun01g-data-mine-r-s/"
    "gh-pages/Assignment/AB_NYC_2019.csv"
)
RAW_FILE = DATA_RAW / "AB_NYC_2019.csv"

# The flow runs every 2 minutes; re-downloading 7 MB each time is wasteful and
# would eventually get us rate-limited. Re-fetch only if the cache is older.
CACHE_TTL_MINUTES = 60

# --- Modelling columns ---------------------------------------------------
TARGET = "price"

NUMERIC_FEATURES = [
    "latitude",
    "longitude",
    "minimum_nights",
    "number_of_reviews",
    "reviews_per_month",
    "calculated_host_listings_count",
    "availability_365",
]

# Low cardinality -> one-hot encoded
LOW_CARD_CATEGORICAL = ["neighbourhood_group", "room_type"]

# 221 distinct values -> frequency encoded instead, to avoid exploding the
# feature matrix with one-hot columns.
HIGH_CARD_CATEGORICAL = ["neighbourhood"]

# Identifier / free-text columns that carry no modelling signal.
DROP_COLUMNS = ["id", "name", "host_id", "host_name", "last_review"]
