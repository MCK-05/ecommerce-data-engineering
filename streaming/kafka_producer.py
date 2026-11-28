
import json
import logging
from datetime import datetime, timezone

from kafka import KafkaProducer


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "order_events"


def create_kafka_producer():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
        acks="all",
        retries=5
    )

    logging.info("Connected to Kafka broker")

    return producer


def publish_order_event(producer, event):
    try:
        future = producer.send(
            KAFKA_TOPIC,
            key=event["order_id"],
            value=event
        )

        metadata = future.get(timeout=10)

        logging.info(
            "Event published successfully | Topic: %s | Partition: %s | Offset: %s",
            metadata.topic,
            metadata.partition,
            metadata.offset
        )

    except Exception:
        logging.exception("Failed to publish order event")
        raise


def main():
    producer = create_kafka_producer()

    event = {
        "event_type": "ORDER_CREATED",
        "order_id": "ORD1001",
        "customer_id": 501,
        "product_id": 1,
        "quantity": 2,
        "unit_price": 9.99,
        "total_amount": 19.98,
        "status": "PLACED",
        "event_timestamp": datetime.now(timezone.utc).isoformat()
    }

    try:
        publish_order_event(producer, event)
    finally:
        producer.close()

    logging.info("Kafka producer execution completed")


if __name__ == "__main__":
    main()
