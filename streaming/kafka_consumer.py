
import json
import logging
from datetime import datetime
from decimal import Decimal, InvalidOperation

from kafka import KafkaConsumer
from kafka.structs import TopicPartition, OffsetAndMetadata

from database.order_event_loader import insert_order_event


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "order_events"


def create_kafka_consumer():
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_SERVER,

        # Use a new group to replay the existing test events.
        group_id="ecommerce-order-postgres-consumer-group",

        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        
    )

    logging.info("Connected to Kafka consumer")
    return consumer


def validate_order_event(event):
    required_fields = [
        "event_type",
        "order_id",
        "customer_id",
        "product_id",
        "quantity",
        "unit_price",
        "total_amount",
        "status",
        "event_timestamp"
    ]

    for field in required_fields:
        if field not in event or event[field] is None:
            raise ValueError(f"Missing required field: {field}")

    if not isinstance(event["order_id"], str) or not event["order_id"].strip():
        raise ValueError("Invalid order_id")

    if event["event_type"] != "ORDER_CREATED":
        raise ValueError("Unsupported event_type")

    if not isinstance(event["customer_id"], int) or isinstance(event["customer_id"], bool):
        raise ValueError("Invalid customer_id")

    if not isinstance(event["product_id"], int) or isinstance(event["product_id"], bool):
        raise ValueError("Invalid product_id")

    if not isinstance(event["quantity"], int) or isinstance(event["quantity"], bool) or event["quantity"] <= 0:
        raise ValueError("Invalid quantity")

    try:
        unit_price = Decimal(str(event["unit_price"]))
        total_amount = Decimal(str(event["total_amount"]))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError("Invalid monetary values")

    if not unit_price.is_finite() or unit_price < 0:
        raise ValueError("Invalid unit_price")

    if not total_amount.is_finite() or total_amount < 0:
        raise ValueError("Invalid total_amount")

    expected_total = unit_price * event["quantity"]

    if total_amount != expected_total:
        raise ValueError("Order total does not match quantity × unit price")

    if not isinstance(event["status"], str) or not event["status"].strip():
        raise ValueError("Invalid order status")

    if not isinstance(event["event_timestamp"], str):
        raise ValueError("Invalid event timestamp")

    datetime.fromisoformat(event["event_timestamp"])



def consume_order_events():
    consumer = create_kafka_consumer()

    try:
        logging.info("Real-time consumer started. Waiting for events...")

        for message in consumer:
            event = message.value

            logging.info(
                "Received event | Order: %s | Partition: %s | Offset: %s",
                event.get("order_id"),
                message.partition,
                message.offset
            )

            validate_order_event(event)

            insert_order_event(
                event,
                message.partition,
                message.offset
            )

            topic_partition = TopicPartition(
                message.topic,
                message.partition
            )

            consumer.commit({
                topic_partition: OffsetAndMetadata(
                    message.offset + 1,
                    ""
                )
            })

            logging.info(
                "Event processed successfully: %s",
                event["order_id"]
            )

    except KeyboardInterrupt:
        logging.info("Consumer shutdown requested")

    except Exception:
        logging.exception("Kafka event processing failed")
        raise

    finally:
        consumer.close()
        logging.info("Kafka consumer closed")



if __name__ == "__main__":
    consume_order_events()
