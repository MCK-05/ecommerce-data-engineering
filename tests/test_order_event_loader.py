
from datetime import datetime, timezone
from uuid import uuid4

from database.order_event_loader import (
    get_db_connection,
    insert_order_event
)


def test_duplicate_order_event_is_ignored():
    order_id = f"ORD_TEST_{uuid4().hex[:12]}"

    event = {
        "event_type": "ORDER_CREATED",
        "order_id": order_id,
        "customer_id": 501,
        "product_id": 1,
        "quantity": 2,
        "unit_price": 19.99,
        "total_amount": 39.98,
        "status": "PLACED",
        "event_timestamp": datetime.now(timezone.utc).isoformat()
    }

    try:
        first_insert = insert_order_event(
            event,
            kafka_partition=0,
            kafka_offset=100
        )

        second_insert = insert_order_event(
            event,
            kafka_partition=0,
            kafka_offset=100
        )

        assert first_insert is True
        assert second_insert is False

    finally:
        connection = get_db_connection()

        try:
            cursor = connection.cursor()
            cursor.execute(
                "DELETE FROM order_events WHERE order_id = %s",
                (order_id,)
            )
            connection.commit()
            cursor.close()
        finally:
            connection.close()
