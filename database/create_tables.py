
import logging
import os
from pathlib import Path

import pg8000
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

SCHEMA_FILE = Path("database/schema.sql")


def create_tables():
    logging.info("Starting database table creation")

    if not SCHEMA_FILE.exists():
        raise FileNotFoundError(f"Schema file not found: {SCHEMA_FILE}")

    schema_sql = SCHEMA_FILE.read_text(encoding="utf-8")

    connection = None

    try:
        connection = pg8000.connect(
            host=os.getenv("DATABASE_HOST", "127.0.0.1"),
            port=int(os.getenv("DATABASE_PORT", "5433")),
            database=os.getenv("DATABASE_NAME", "ecommerce_db"),
            user=os.getenv("DATABASE_USER", "ecommerce_user"),
            password=os.getenv("DATABASE_PASSWORD", "ecommerce_pass")
        )

        cursor = connection.cursor()
        cursor.execute(schema_sql)
        connection.commit()
        cursor.close()

        logging.info("Database tables created successfully")

    except Exception:
        if connection:
            connection.rollback()

        logging.exception("Table creation failed")
        raise

    finally:
        if connection:
            connection.close()


if __name__ == "__main__":
    create_tables()
