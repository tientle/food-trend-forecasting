import json
from pathlib import Path

import joblib
import numpy as np
import pandas as pd

from src.features import FEATURES, calculate_features


PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_PATH = (
    PROJECT_ROOT
    / "data/processed/food_search_observations.csv"
)

FORECAST_PATH = (
    PROJECT_ROOT
    / "data/processed/food_trend_forecasts.csv"
)


def test_insufficient_history():
    history = [
        {
            "event_timestamp": "2026-01-04",
            "search_interest": 20
        }
    ]

    assert calculate_features(history) is None


def test_zero_search_interest():
    history = [
        {
            "event_timestamp": timestamp,
            "search_interest": 0
        }
        for timestamp in pd.date_range(
            "2024-01-07",
            periods=56,
            freq="W"
        )
    ]

    assert calculate_features(history) is None


def test_notebook_feature_parity():
    observations = pd.read_csv(
        DATA_PATH,
        parse_dates=["event_timestamp"]
    )

    forecasts = pd.read_csv(FORECAST_PATH)

    forecast_date = observations[
        "event_timestamp"
    ].max()

    expected_terms = set(forecasts["search_term"])
    actual_terms = set()

    checked = 0

    for term, group in observations.groupby("search_term"):
        history = group[
            group["event_timestamp"] <= forecast_date
        ].sort_values("event_timestamp")

        result = calculate_features(
            history.to_dict("records")
        )

        if result is None:
            continue

        actual_terms.add(term)

        assert term in expected_terms, (
            f"Unexpected eligible food: {term}"
        )

        expected = forecasts[
            forecasts["search_term"] == term
        ].iloc[0]

        for feature in FEATURES:
            actual_value = result["features"][feature]
            expected_value = float(expected[feature])

            assert np.isclose(
                actual_value,
                expected_value,
                rtol=1e-8,
                atol=1e-10
            ), (
                f"{term} | {feature}: "
                f"expected {expected_value}, "
                f"got {actual_value}"
            )

            checked += 1

    assert actual_terms == expected_terms

    print(f"\nEligible foods: {len(actual_terms)}")
    print(f"Feature values verified: {checked}")


def test_notebook_prediction_parity():
    model = joblib.load(
        PROJECT_ROOT / "models/food_trend_model.joblib"
    )

    with open(
        PROJECT_ROOT / "models/model_metadata.json"
    ) as f:
        metadata = json.load(f)

    observations = pd.read_csv(
        DATA_PATH,
        parse_dates=["event_timestamp"]
    )

    forecasts = pd.read_csv(FORECAST_PATH)

    forecast_date = observations[
        "event_timestamp"
    ].max()

    threshold = metadata["classification_threshold"]

    checked = 0
    alerts = 0

    for _, expected in forecasts.iterrows():
        term = expected["search_term"]

        history = observations[
            (observations["search_term"] == term)
            & (
                observations["event_timestamp"]
                <= forecast_date
            )
        ].sort_values("event_timestamp")

        result = calculate_features(
            history.to_dict("records")
        )

        assert result is not None

        model_input = pd.DataFrame(
            [result["features"]],
            columns=metadata["feature_names"]
        )

        probability = float(
            model.predict_proba(model_input)[0, 1]
        )

        growth_alert = probability >= threshold

        assert np.isclose(
            probability,
            float(expected["predicted_probability"]),
            rtol=1e-8,
            atol=1e-10
        ), f"Prediction mismatch: {term}"

        expected_alert = (
            str(expected["growth_alert"]).strip().lower()
            in {"true", "1"}
        )

        assert growth_alert == expected_alert, (
            f"Alert mismatch: {term}"
        )

        checked += 1
        alerts += int(growth_alert)

    print(f"\nPredictions verified: {checked}")
    print(f"Growth alerts: {alerts}")