import json

import psycopg2
from confluent_kafka import Consumer, KafkaException

from src.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    KAFKA_STORAGE_GROUP,
    POSTGRES_CONFIG
)


INSERT_QUERY = """
    INSERT INTO food_search_observations (
        event_id,
        event_timestamp,
        search_term,
        search_interest,
        region,
        source,
        selection_group,
        quality_status,
        is_partial
    )
    VALUES (
        %(event_id)s,
        %(event_timestamp)s,
        %(search_term)s,
        %(search_interest)s,
        %(region)s,
        %(source)s,
        %(selection_group)s,
        %(quality_status)s,
        %(is_partial)s
    )
    ON CONFLICT DO NOTHING;
"""


def create_consumer():
    """Connect to Kafka using the storage consumer group."""

    return Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": KAFKA_STORAGE_GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False
    })


def store_event(connection, event):
    """Insert an event into PostgreSQL."""

    with connection:
        with connection.cursor() as cursor:
            cursor.execute(INSERT_QUERY, event)
            inserted = cursor.rowcount == 1

    return inserted


def main():

    consumer = create_consumer()
    connection = None

    received = 0
    inserted = 0
    duplicates = 0

    try:
        connection = psycopg2.connect(**POSTGRES_CONFIG)

        consumer.subscribe([KAFKA_TOPIC])

        print("=" * 50)
        print("FOOD TREND STORAGE CONSUMER")
        print("=" * 50)
        print(f"Topic: {KAFKA_TOPIC}")
        print(f"Consumer group: {KAFKA_STORAGE_GROUP}")
        print("Connected to PostgreSQL.")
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

            was_inserted = store_event(connection, event)

            if was_inserted:
                inserted += 1
            else:
                duplicates += 1

            # Commit Kafka offset only after database success
            consumer.commit(
                message=message,
                asynchronous=False
            )

            if received <= 10 or received % 100 == 0:
                print(
                    f"Received: {received:,} | "
                    f"Inserted: {inserted:,} | "
                    f"Duplicates: {duplicates:,} | "
                    f"{event['search_term']} | "
                    f"Interest: {event['search_interest']}"
                )

    except KeyboardInterrupt:
        print("\nStorage consumer stopped.")

    finally:
        consumer.close()

        if connection is not None:
            connection.close()

        print("\n" + "=" * 50)
        print("STORAGE CONSUMER SUMMARY")
        print("=" * 50)
        print(f"Events received: {received:,}")
        print(f"Rows inserted: {inserted:,}")
        print(f"Duplicates skipped: {duplicates:,}")


if __name__ == "__main__":
    main()