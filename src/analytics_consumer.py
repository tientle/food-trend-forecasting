import json
import hashlib

import joblib
import pandas as pd
import psycopg2

from psycopg2.extras import Json
from confluent_kafka import Consumer, KafkaException

from src.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    KAFKA_ANALYTICS_GROUP,
    POSTGRES_CONFIG,
    MODEL_PATH,
    MODEL_METADATA_PATH
)

from src.features import (
    calculate_features,
    MINIMUM_HISTORY
)


PREDICTION_START = pd.Timestamp(
    "2026-01-01",
    tz="UTC"
)


CREATE_HISTORY_TABLE = """
    CREATE TABLE IF NOT EXISTS analytics_history (
        event_id TEXT PRIMARY KEY,
        event_timestamp TIMESTAMPTZ NOT NULL,
        search_term TEXT NOT NULL,
        region TEXT NOT NULL,
        search_interest INTEGER NOT NULL,
        UNIQUE (search_term, region, event_timestamp)
    );

    CREATE INDEX IF NOT EXISTS idx_analytics_history
    ON analytics_history (
        search_term,
        region,
        event_timestamp DESC
    );
"""


INSERT_HISTORY = """
    INSERT INTO analytics_history (
        event_id,
        event_timestamp,
        search_term,
        region,
        search_interest
    )
    VALUES (
        %(event_id)s,
        %(event_timestamp)s,
        %(search_term)s,
        %(region)s,
        %(search_interest)s
    )
    ON CONFLICT DO NOTHING;
"""


SELECT_HISTORY = """
    SELECT event_timestamp, search_interest
    FROM analytics_history
    WHERE search_term = %s
      AND region = %s
      AND event_timestamp <= %s
    ORDER BY event_timestamp DESC
    LIMIT %s;
"""


INSERT_PREDICTION = """
    INSERT INTO food_trend_predictions (
        prediction_id,
        event_id,
        search_term,
        region,
        forecast_date,
        forecast_end_date,
        search_interest,
        rolling_mean_4w,
        rolling_mean_12w,
        growth_4w,
        growth_12w,
        growth_yoy,
        predicted_probability,
        classification_threshold,
        growth_alert,
        model_name,
        features
    )
    VALUES (
        %(prediction_id)s,
        %(event_id)s,
        %(search_term)s,
        %(region)s,
        %(forecast_date)s,
        %(forecast_end_date)s,
        %(search_interest)s,
        %(rolling_mean_4w)s,
        %(rolling_mean_12w)s,
        %(growth_4w)s,
        %(growth_12w)s,
        %(growth_yoy)s,
        %(predicted_probability)s,
        %(classification_threshold)s,
        %(growth_alert)s,
        %(model_name)s,
        %(features)s
    )
    ON CONFLICT DO NOTHING;
"""


def create_consumer():
    return Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": KAFKA_ANALYTICS_GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False
    })


def load_model():
    model = joblib.load(MODEL_PATH)

    with open(MODEL_METADATA_PATH) as f:
        metadata = json.load(f)

    assert list(model.feature_names_in_) == (
        metadata["feature_names"]
    )

    # Avoid excessive parallelism for single-event inference
    model.set_params(n_jobs=1)

    return model, metadata


def initialize_history(connection):
    with connection:
        with connection.cursor() as cursor:
            cursor.execute(CREATE_HISTORY_TABLE)


def create_prediction_id(event_id):
    identifier = f"{event_id}|random_forest|12w"

    return hashlib.sha256(
        identifier.encode("utf-8")
    ).hexdigest()


def process_event(connection, event, model, metadata):

    timestamp = pd.to_datetime(
        event["event_timestamp"],
        utc=True
    )

    with connection:
        with connection.cursor() as cursor:

            # Persist the incoming observation
            cursor.execute(INSERT_HISTORY, event)

            if cursor.rowcount == 0:
                return "duplicate", None

            # Earlier observations build historical windows
            if timestamp < PREDICTION_START:
                return "warmup", None

            # Retrieve only information available at this date
            cursor.execute(
                SELECT_HISTORY,
                (
                    event["search_term"],
                    event["region"],
                    event["event_timestamp"],
                    MINIMUM_HISTORY
                )
            )

            rows = cursor.fetchall()

            history = [
                {
                    "event_timestamp": row[0],
                    "search_interest": row[1]
                }
                for row in reversed(rows)
            ]

            result = calculate_features(history)

            if result is None:
                return "ineligible", None

            features = result["features"]

            model_input = pd.DataFrame(
                [features],
                columns=metadata["feature_names"]
            )

            probability = float(
                model.predict_proba(model_input)[0, 1]
            )

            threshold = float(
                metadata["classification_threshold"]
            )

            horizon = int(
                metadata["forecast_horizon_weeks"]
            )

            forecast_end = timestamp + pd.Timedelta(
                weeks=horizon
            )

            prediction = {
                "prediction_id": create_prediction_id(
                    event["event_id"]
                ),
                "event_id": event["event_id"],
                "search_term": event["search_term"],
                "region": event["region"],
                "forecast_date": timestamp.isoformat(),
                "forecast_end_date": forecast_end.isoformat(),
                "search_interest": event["search_interest"],
                "rolling_mean_4w": result["rolling_mean_4w"],
                "rolling_mean_12w": result["rolling_mean_12w"],
                "growth_4w": features["growth_4w"],
                "growth_12w": features["growth_12w"],
                "growth_yoy": features["growth_yoy"],
                "predicted_probability": probability,
                "classification_threshold": threshold,
                "growth_alert": probability >= threshold,
                "model_name": metadata["model_name"],
                "features": Json(features)
            }

            cursor.execute(
                INSERT_PREDICTION,
                prediction
            )

            if cursor.rowcount == 0:
                return "duplicate", None

            return "predicted", prediction


def main():

    model, metadata = load_model()

    consumer = create_consumer()
    connection = None

    received = 0
    warmup = 0
    duplicates = 0
    ineligible = 0
    predictions = 0
    alerts = 0

    try:
        connection = psycopg2.connect(
            **POSTGRES_CONFIG
        )

        initialize_history(connection)

        consumer.subscribe([KAFKA_TOPIC])

        print("=" * 50)
        print("FOOD TREND ANALYTICS CONSUMER")
        print("=" * 50)
        print(f"Topic: {KAFKA_TOPIC}")
        print(f"Consumer group: {KAFKA_ANALYTICS_GROUP}")
        print(f"Model: {metadata['model_name']}")
        print(
            f"Threshold: "
            f"{metadata['classification_threshold']}"
        )
        print(
            f"Forecast horizon: "
            f"{metadata['forecast_horizon_weeks']} weeks"
        )
        print(f"Prediction start: {PREDICTION_START}")
        print("Waiting for events...")
        print("=" * 50)

        while True:

            message = consumer.poll(timeout=1.0)

            if message is None:
                continue

            if message.error():
                raise KafkaException(message.error())

            event = json.loads(
                message.value().decode("utf-8")
            )

            received += 1

            status, prediction = process_event(
                connection,
                event,
                model,
                metadata
            )

            if status == "duplicate":
                duplicates += 1

            elif status == "warmup":
                warmup += 1

            elif status == "ineligible":
                ineligible += 1

            elif status == "predicted":
                predictions += 1
                alerts += int(prediction["growth_alert"])

                if predictions <= 10 or predictions % 100 == 0:

                    print(
                        f"PREDICTION | "
                        f"{prediction['search_term']} | "
                        f"{prediction['forecast_date']} | "
                        f"Probability: "
                        f"{prediction['predicted_probability']:.3f} | "
                        f"Alert: {prediction['growth_alert']}"
                    )

            # Commit only after the database transaction succeeds
            consumer.commit(
                message=message,
                asynchronous=False
            )

            if received <= 10 or received % 500 == 0:
                print(
                    f"Received: {received:,} | "
                    f"Warmup: {warmup:,} | "
                    f"Duplicates: {duplicates:,} | "
                    f"Ineligible: {ineligible:,} | "
                    f"Predictions: {predictions:,} | "
                    f"Alerts: {alerts:,}"
                )

    except KeyboardInterrupt:
        print("\nAnalytics consumer stopped.")

    finally:
        consumer.close()

        if connection is not None:
            connection.close()

        print("\n" + "=" * 50)
        print("ANALYTICS CONSUMER SUMMARY")
        print("=" * 50)
        print(f"Events received: {received:,}")
        print(f"Warmup observations: {warmup:,}")
        print(f"Duplicates skipped: {duplicates:,}")
        print(f"Ineligible observations: {ineligible:,}")
        print(f"Predictions generated: {predictions:,}")
        print(f"Growth alerts: {alerts:,}")


if __name__ == "__main__":
    main()