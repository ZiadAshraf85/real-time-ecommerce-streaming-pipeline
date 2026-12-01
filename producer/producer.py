"""Generate synthetic e-commerce events and publish them to Kafka."""

import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone

from faker import Faker

try:
    from .event_contract import validate_event
except ImportError:  # Support direct execution inside the producer container.
    from event_contract import validate_event

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
)
LOGGER = logging.getLogger("ecommerce-producer")
FAKE = Faker()
CATEGORIES = ("electronics", "clothing", "food", "sports", "books")


def generate_event() -> dict:
    """Create one event. ``amount`` is a unit price; revenue is amount * quantity."""
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": FAKE.numerify("USR-#####"),
        "product_id": FAKE.numerify("PROD-###"),
        "category": random.choice(CATEGORIES),
        "amount": round(random.uniform(5.0, 500.0), 2),
        "quantity": random.randint(1, 10),
        "country": FAKE.country_code(),
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
    }


def main() -> None:
    # Import here so the event contract can be unit-tested without a Kafka client.
    from kafka import KafkaProducer

    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
    topic = os.getenv("TOPIC", "events")
    delay_ms = int(os.getenv("DELAY_MS", "500"))
    if delay_ms <= 0:
        raise ValueError("DELAY_MS must be a positive integer")

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        retries=10,
        max_in_flight_requests_per_connection=1,
        request_timeout_ms=30_000,
        max_block_ms=30_000,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )

    LOGGER.info("Publishing to topic '%s' at %s every %s ms", topic, bootstrap_servers, delay_ms)
    try:
        while True:
            event = generate_event()
            is_valid, reason = validate_event(event)
            if not is_valid:
                LOGGER.error("Generated event failed validation: %s", reason)
                continue

            try:
                metadata = producer.send(topic, event).get(timeout=30)
                LOGGER.info(
                    "Published event_id=%s topic=%s partition=%s offset=%s revenue=%.2f",
                    event["event_id"], metadata.topic, metadata.partition,
                    metadata.offset, event["amount"] * event["quantity"],
                )
            except Exception:
                LOGGER.exception("Failed to publish event_id=%s", event["event_id"])
                time.sleep(2)
            time.sleep(delay_ms / 1000)
    except KeyboardInterrupt:
        LOGGER.info("Shutdown requested")
    finally:
        producer.flush(timeout=30)
        producer.close(timeout=30)


if __name__ == "__main__":
    main()
