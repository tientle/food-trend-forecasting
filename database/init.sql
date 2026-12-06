CREATE TABLE IF NOT EXISTS food_search_observations (
    event_id TEXT PRIMARY KEY,
    event_timestamp TIMESTAMPTZ NOT NULL,
    search_term TEXT NOT NULL,
    search_interest INTEGER NOT NULL
        CHECK (search_interest BETWEEN 0 AND 100),
    region TEXT NOT NULL,
    source TEXT NOT NULL,
    selection_group TEXT NOT NULL,
    quality_status TEXT NOT NULL,
    is_partial BOOLEAN NOT NULL DEFAULT FALSE,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (search_term, region, event_timestamp)
);

CREATE INDEX IF NOT EXISTS idx_observations_term_timestamp
ON food_search_observations (
    search_term,
    event_timestamp DESC
);


CREATE TABLE IF NOT EXISTS food_trend_predictions (
    prediction_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL,
    search_term TEXT NOT NULL,
    region TEXT NOT NULL,
    forecast_date TIMESTAMPTZ NOT NULL,
    forecast_end_date TIMESTAMPTZ NOT NULL,

    search_interest INTEGER NOT NULL,
    rolling_mean_4w DOUBLE PRECISION,
    rolling_mean_12w DOUBLE PRECISION,

    growth_4w DOUBLE PRECISION,
    growth_12w DOUBLE PRECISION,
    growth_yoy DOUBLE PRECISION,

    predicted_probability DOUBLE PRECISION NOT NULL
        CHECK (predicted_probability BETWEEN 0 AND 1),

    classification_threshold DOUBLE PRECISION NOT NULL
        CHECK (classification_threshold BETWEEN 0 AND 1),

    growth_alert BOOLEAN NOT NULL,
    model_name TEXT NOT NULL,
    features JSONB NOT NULL,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (search_term, region, forecast_date)
);

CREATE INDEX IF NOT EXISTS idx_predictions_term_date
ON food_trend_predictions (
    search_term,
    forecast_date DESC
);

CREATE INDEX IF NOT EXISTS idx_predictions_alert
ON food_trend_predictions (
    growth_alert,
    forecast_date DESC
);