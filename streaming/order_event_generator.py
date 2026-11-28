
import logging
from datetime import datetime, timezone

from streaming.kafka_producer import (
    create_kafka_producer,
    publish_order_event
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


def generate_order_events():
    orders = [
        {
            "order_id": "ORD1002",
            "customer_id": 502,
            "product_id": 2,
            "quantity": 1,
            "unit_price": 12.99
        },
        {
            "order_id": "ORD1003",
            "customer_id": 503,
            "product_id": 3,
            "quantity": 3,
            "unit_price": 8.99
        },
        {
            "order_id": "ORD1004",
            "customer_id": 504,
            "product_id": 4,
            "quantity": 2,
            "unit_price": 15.50
        },
        {
            "order_id": "ORD1005",
            "customer_id": 505,
            "product_id": 5,
            "quantity": 1,
            "unit_price": 25.00
        },
        {
            "order_id": "ORD1006",
            "customer_id": 506,
            "product_id": 6,
            "quantity": 4,
            "unit_price": 5.99
        },
        {
            "order_id": "ORD1008",
            "customer_id": 508,
            "product_id": 8,
            "quantity": 2,
            "unit_price": 49.99
        }
    ]

    events = []

    for order in orders:
        event = {
            "event_type": "ORDER_CREATED",
            **order,
            "total_amount": round(
                order["quantity"] * order["unit_price"], 2
            ),
            "status": "PLACED",
            "event_timestamp": datetime.now(
                timezone.utc
            ).isoformat()
        }

        events.append(event)

    return events


def main():
    producer = create_kafka_producer()

    try:
        events = generate_order_events()

        logging.info(
            "Generated %s synthetic order events",
            len(events)
        )

        for event in events:
            publish_order_event(producer, event)

    finally:
        producer.close()

    logging.info("Order event generation completed")


if __name__ == "__main__":
    main()
