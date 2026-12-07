import numpy as np
import pandas as pd


FEATURES = [
    "growth_4w",
    "growth_12w",
    "growth_yoy",
    "momentum_4_12",
    "momentum_12_26",
    "momentum_12_52",
    "relative_volatility_12w",
    "nonzero_ratio_12w",
    "current_relative_interest",
    "week_sin",
    "week_cos"
]

MINIMUM_HISTORY = 56
MINIMUM_NONZERO_WEEKS = 8


def safe_ratio(numerator, denominator):
    """Avoid division by zero."""

    if denominator == 0:
        return np.nan

    return numerator / denominator


def calculate_features(history):
    """
    Calculate model features using observations available
    at the current event timestamp.

    History must contain one food search series,
    ordered chronologically.
    """

    if len(history) < MINIMUM_HISTORY:
        return None

    df = pd.DataFrame(history)

    df["event_timestamp"] = pd.to_datetime(
        df["event_timestamp"],
        utc=True
    )

    df = (
        df.drop_duplicates("event_timestamp")
        .sort_values("event_timestamp")
        .reset_index(drop=True)
    )

    if len(df) < MINIMUM_HISTORY:
        return None

    values = df["search_interest"].astype(float)

    # Historical rolling averages
    mean_4w = values.iloc[-4:].mean()
    mean_12w = values.iloc[-12:].mean()
    mean_26w = values.iloc[-26:].mean()
    mean_52w = values.iloc[-52:].mean()

    # Previous non-overlapping periods
    previous_mean_4w = values.iloc[-8:-4].mean()
    previous_mean_12w = values.iloc[-24:-12].mean()

    # Same four-week period one year earlier
    previous_year_mean_4w = (
        values.iloc[-56:-52].mean()
    )

    # Recent search activity
    nonzero_weeks_12w = int(
        values.iloc[-12:].gt(0).sum()
    )

    # Eligibility requirements
    if nonzero_weeks_12w < MINIMUM_NONZERO_WEEKS:
        return None

    if mean_12w <= 0:
        return None

    # Relative volatility
    std_12w = values.iloc[-12:].std(ddof=1)

    # Seasonal features
    timestamp = df["event_timestamp"].iloc[-1]
    week_of_year = timestamp.isocalendar().week

    week_sin = np.sin(
        2 * np.pi * week_of_year / 52.1775
    )

    week_cos = np.cos(
        2 * np.pi * week_of_year / 52.1775
    )

    current_interest = float(values.iloc[-1])

    features = {
        "growth_4w": (
            safe_ratio(mean_4w, previous_mean_4w) - 1
        ),
        "growth_12w": (
            safe_ratio(mean_12w, previous_mean_12w) - 1
        ),
        "growth_yoy": (
            safe_ratio(
                mean_4w,
                previous_year_mean_4w
            ) - 1
        ),
        "momentum_4_12": safe_ratio(
            mean_4w, mean_12w
        ),
        "momentum_12_26": safe_ratio(
            mean_12w, mean_26w
        ),
        "momentum_12_52": safe_ratio(
            mean_12w, mean_52w
        ),
        "relative_volatility_12w": safe_ratio(
            std_12w, mean_12w
        ),
        "nonzero_ratio_12w": nonzero_weeks_12w / 12,
        "current_relative_interest": safe_ratio(
            current_interest, mean_12w
        ),
        "week_sin": week_sin,
        "week_cos": week_cos
    }

    # Reject incomplete or invalid feature vectors
    if not all(
        np.isfinite(value)
        for value in features.values()
    ):
        return None

    return {
        "features": {
            name: float(value)
            for name, value in features.items()
        },
        "rolling_mean_4w": float(mean_4w),
        "rolling_mean_12w": float(mean_12w),
        "nonzero_weeks_12w": nonzero_weeks_12w
    }