"""Shared paths and constants for the pipeline.

Keeping these in one place means the Prefect flow, the standalone stages and the
API scripts all agree on where things live.
"""
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_RAW = PROJECT_ROOT / "data" / "raw"
FIGURES = PROJECT_ROOT / "outputs" / "figures"

for _d in (DATA_RAW, FIGURES):
    _d.mkdir(parents=True, exist_ok=True)

# --- Dataset -------------------------------------------------------------
# NYC Airbnb Open Data (AB_NYC_2019): 48,895 listings x 16 columns.
# Sourced from Kaggle, which is the public repository the assignment names.
# Public dataset: API credentials are optional - see .env.example.
KAGGLE_DATASET = "dgomonov/new-york-city-airbnb-open-data"
KAGGLE_CSV_NAME = "AB_NYC_2019.csv"

RAW_FILE = DATA_RAW / KAGGLE_CSV_NAME

# The flow runs every 2 minutes; re-pulling the dataset each time is wasteful
# and would eventually get us throttled. Re-fetch only if the cache is older.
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

# --- Price model ---------------------------------------------------------
# The business case predicts price from what is known when a listing is
# created, so columns that only exist after it has been live are excluded.
NOT_KNOWN_AT_CREATION = [
    "number_of_reviews",
    "reviews_per_month",
    "calculated_host_listings_count",
]

# Identifier / free-text columns that carry no modelling signal.
DROP_COLUMNS = ["id", "name", "host_id", "host_name", "last_review"]
