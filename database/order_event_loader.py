
import logging
import os
from datetime import datetime
from decimal import Decimal

import pg8000
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger(__name__)


def get_db_connection():
    return pg8000.connect(
        host=os.getenv("DATABASE_HOST", "127.0.0.1"),
        port=int(os.getenv("DATABASE_PORT", "5433")),
        database=os.getenv("DATABASE_NAME", "ecommerce_db"),
        user=os.getenv("DATABASE_USER", "ecommerce_user"),
        password=os.getenv("DATABASE_PASSWORD", "ecommerce_pass")
    )


def insert_order_event(event, kafka_partition, kafka_offset):
    connection = None

    try:
        connection = get_db_connection()
        cursor = connection.cursor()

        cursor.execute(
            """
            INSERT INTO order_events (
                order_id,
                event_type,
                customer_id,
                product_id,
                quantity,
                unit_price,
                total_amount,
                status,
                event_timestamp,
                kafka_partition,
                kafka_offset
            )
            VALUES (
                %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s
            )
            ON CONFLICT (order_id) DO NOTHING
            """,
            (
                event["order_id"],
                event["event_type"],
                event["customer_id"],
                event["product_id"],
                event["quantity"],
                Decimal(str(event["unit_price"])),
                Decimal(str(event["total_amount"])),
                event["status"],
                datetime.fromisoformat(event["event_timestamp"]),
                kafka_partition,
                kafka_offset
            )
        )

        inserted = cursor.rowcount == 1

        connection.commit()
        cursor.close()

        if inserted:
            logger.info(
                "Order event stored successfully: %s",
                event["order_id"]
            )
        else:
            logger.info(
                "Duplicate event skipped: %s",
                event["order_id"]
            )

        return inserted

    except Exception:
        if connection:
            connection.rollback()

        logger.exception(
            "Failed to store order event: %s",
            event.get("order_id")
        )
        raise

    finally:
        if connection:
            connection.close()
