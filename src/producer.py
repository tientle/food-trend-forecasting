import argparse
import hashlib
import json
import time

import pandas as pd
from confluent_kafka import Producer

from src.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    DATA_PATH,
    REPLAY_INTERVAL_SECONDS
)


def create_event_id(search_term, region, timestamp):
    """Generate a deterministic ID for each observation."""

    identifier = f"{search_term}|{region}|{timestamp}"

    return hashlib.sha256(
        identifier.encode("utf-8")
    ).hexdigest()


def delivery_report(error, message):
    """Report Kafka delivery failures."""

    if error is not None:
        delivery_errors.append(str(error))
        print(f"Delivery failed: {error}")


delivery_errors = []


def load_observations():
    """Load and sort observations chronologically."""

    df = pd.read_csv(DATA_PATH)

    df["event_timestamp"] = pd.to_datetime(
        df["event_timestamp"],
        utc=True
    )

    df = df.sort_values(
        ["event_timestamp", "search_term"]
    ).reset_index(drop=True)

    return df


def create_event(row):
    """Convert a dataset row into a Kafka event."""

    timestamp = row["event_timestamp"].isoformat()

    return {
        "event_id": create_event_id(
            row["search_term"],
            row["region"],
            timestamp
        ),
        "event_timestamp": timestamp,
        "search_term": str(row["search_term"]),
        "search_interest": int(row["search_interest"]),
        "region": str(row["region"]),
        "source": str(row["source"]),
        "selection_group": str(row["selection_group"]),
        "quality_status": str(row["quality_status"]),
        "is_partial": str(
            row["is_partial"]
        ).strip().lower() in {"true", "1"}
    }


def main():
    parser = argparse.ArgumentParser(
        description="Replay historical food search observations"
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional maximum number of events to produce"
    )

    parser.add_argument(
        "--interval",
        type=float,
        default=REPLAY_INTERVAL_SECONDS,
        help="Seconds between events"
    )

    args = parser.parse_args()

    if args.interval < 0:
        parser.error("--interval must be nonnegative")

    if args.limit is not None and args.limit < 1:
        parser.error("--limit must be positive")

    df = load_observations()

    if args.limit is not None:
        df = df.head(args.limit)

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "client.id": "food-trend-producer",
        "enable.idempotence": True,
        "acks": "all"
    })

    print("=" * 50)
    print("FOOD TREND EVENT PRODUCER")
    print("=" * 50)
    print(f"Topic: {KAFKA_TOPIC}")
    print(f"Events: {len(df):,}")
    print(f"Replay interval: {args.interval} seconds")
    print(f"First observation: {df['event_timestamp'].min()}")
    print(f"Last observation: {df['event_timestamp'].max()}")
    print("=" * 50)

    start_time = time.monotonic()
    count = 0

    try:
        for _, row in df.iterrows():

            event = create_event(row)

            # Keep observations for each term in one partition
            message_key = (
                f"{event['region']}|{event['search_term']}"
            )

            while True:
                try:
                    producer.produce(
                        topic=KAFKA_TOPIC,
                        key=message_key.encode("utf-8"),
                        value=json.dumps(event).encode("utf-8"),
                        callback=delivery_report
                    )
                    break
                except BufferError:
                    producer.poll(1)

            producer.poll(0)

            count += 1

            if count % 100 == 0 or count == 1:
                print(
                    f"[{count:,}/{len(df):,}] "
                    f"{event['event_timestamp']} | "
                    f"{event['search_term']} | "
                    f"Interest: {event['search_interest']}"
                )

            time.sleep(args.interval)

    except KeyboardInterrupt:
        print("\nReplay stopped by user.")

    finally:
        remaining = producer.flush(30)

        elapsed = time.monotonic() - start_time

        print("\n" + "=" * 50)
        print("REPLAY SUMMARY")
        print("=" * 50)
        print(f"Events queued: {count:,}")
        print(f"Delivery errors: {len(delivery_errors)}")
        print(f"Undelivered events: {remaining}")
        print(f"Elapsed time: {elapsed:.2f} seconds")

        if remaining or delivery_errors:
            raise RuntimeError("Kafka delivery was incomplete")


if __name__ == "__main__":
    main()