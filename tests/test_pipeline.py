"""Unit tests on a small made-up frame, so no dataset or network is needed."""
import numpy as np
import pandas as pd
import pytest

from src import eda, ingest, preprocess
from src.config import NOT_KNOWN_AT_CREATION, TARGET


@pytest.fixture
def listings() -> pd.DataFrame:
    rng = np.random.default_rng(0)
    n = 200
    room = rng.choice(["Entire home/apt", "Private room", "Shared room"], n)
    reviews = rng.integers(0, 5, n)
    base = pd.Series(room).map({"Entire home/apt": 200, "Private room": 80, "Shared room": 40})
    price = (base + rng.integers(-10, 10, n)).to_numpy(copy=True)
    price[0] = 0  # invalid listing that cleaning must remove
    return pd.DataFrame({
        "id": range(n),
        "name": "flat",
        "host_id": range(n),
        "host_name": "host",
        "neighbourhood_group": rng.choice(["Manhattan", "Brooklyn", "Queens"], n),
        "neighbourhood": rng.choice(list("abcdefgh"), n),
        "latitude": rng.uniform(40.5, 40.9, n),
        "longitude": rng.uniform(-74.2, -73.7, n),
        "room_type": room,
        TARGET: price,
        "minimum_nights": rng.integers(1, 30, n),
        "number_of_reviews": reviews,
        "last_review": None,
        "reviews_per_month": np.where(reviews == 0, np.nan, reviews / 2),
        "calculated_host_listings_count": rng.integers(1, 4, n),
        "availability_365": rng.integers(0, 366, n),
    })


@pytest.fixture
def cleaned(listings) -> pd.DataFrame:
    return preprocess.clean(listings)[0]


def test_clean_removes_ids_and_free_listings(listings, cleaned):
    assert not {"id", "name", "host_id", "host_name", "last_review"} & set(cleaned.columns)
    assert (cleaned[TARGET] > 0).all()
    assert len(cleaned) == len(listings) - 1


def test_never_reviewed_listings_get_zero(cleaned):
    never = cleaned["number_of_reviews"] == 0
    assert never.any()
    imputed, report = preprocess.impute_numeric(cleaned)
    assert (imputed.loc[never, "reviews_per_month"] == 0).all()
    assert report.loc[0, "values_imputed"] == never.sum()


def test_other_gaps_still_get_the_median(cleaned):
    reviewed = cleaned.index[cleaned["number_of_reviews"] > 0][0]
    cleaned.loc[reviewed, "reviews_per_month"] = np.nan
    expected = cleaned["reviews_per_month"].where(cleaned["number_of_reviews"] > 0, 0).median()
    imputed, _ = preprocess.impute_numeric(cleaned)
    assert imputed.loc[reviewed, "reviews_per_month"] == expected


def test_normalize_centres_features_and_keeps_price(cleaned):
    imputed, _ = preprocess.impute_numeric(cleaned)
    scaled, report = preprocess.normalize(imputed)
    assert report["scaled_mean"].abs().max() < 1e-6
    assert scaled[TARGET].equals(imputed[TARGET])


def test_encoding_leaves_only_numbers(cleaned):
    encoded, _ = eda.encode_features(preprocess.impute_numeric(cleaned)[0])
    assert encoded.select_dtypes(exclude="number").empty


def test_importance_uses_only_creation_time_attributes(cleaned):
    encoded, _ = eda.encode_features(preprocess.impute_numeric(cleaned)[0])
    report, metrics = eda.feature_importance(encoded, n_estimators=20, n_repeats=2)
    assert set(report["feature"]) == {"location", "room_type", "minimum_nights", "availability_365"}
    assert not set(report["feature"]) & set(NOT_KNOWN_AT_CREATION)
    assert report.loc[0, "feature"] == "room_type"  # price was built from it
    assert metrics["test_mae_usd"] < metrics["baseline_mae_usd"]


def test_missing_kaggle_token_is_not_an_error(monkeypatch, tmp_path):
    for name in ("KAGGLE_API_TOKEN", "KAGGLE_USERNAME", "KAGGLE_KEY"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(ingest, "PROJECT_ROOT", tmp_path)  # no .env here
    ingest._load_credentials()
