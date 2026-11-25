
import os
import logging

from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

DATABASE_URL = URL.create(
    drivername="postgresql+pg8000",
    username=os.getenv("DATABASE_USER", "ecommerce_user"),
    password=os.getenv("DATABASE_PASSWORD", "ecommerce_pass"),
    host=os.getenv("DATABASE_HOST", "localhost"),
    port=int(os.getenv("DATABASE_PORT", "5433")),
    database=os.getenv("DATABASE_NAME", "ecommerce_db"),
)

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True
)


def test_connection():
    try:
        with engine.connect() as connection:
            result = connection.execute(text("SELECT version()"))
            version = result.scalar()

            logging.info("Successfully connected to PostgreSQL")
            logging.info("Database version: %s", version)

    except Exception:
        logging.exception("PostgreSQL connection failed")
        raise


if __name__ == "__main__":
    test_connection()
