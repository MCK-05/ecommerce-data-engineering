import os
import logging
from pathlib import Path

import pandas as pd
import pg8000
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

INPUT_FILE = Path("data/processed/products.csv")


def load_products():
    logging.info("Starting product data loading")

    if not INPUT_FILE.exists():
        raise FileNotFoundError(f"Input file not found: {INPUT_FILE}")

    df = pd.read_csv(INPUT_FILE)

    logging.info("Products read from CSV: %s", len(df))

    columns = [
        "product_id",
        "product_name",
        "category",
        "price",
        "discount_percentage",
        "rating",
        "stock",
        "brand",
        "discounted_price",
        "stock_status"
    ]

    records = []

    for record in df[columns].to_dict(orient="records"):
        values = tuple(
            None if pd.isna(value)
            else value.item() if hasattr(value, "item")
            else value
            for value in record.values()
        )
        records.append(values)

    insert_query = """
        INSERT INTO products (
            product_id,
            product_name,
            category,
            price,
            discount_percentage,
            rating,
            stock,
            brand,
            discounted_price,
            stock_status
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (product_id) DO UPDATE SET
            product_name = EXCLUDED.product_name,
            category = EXCLUDED.category,
            price = EXCLUDED.price,
            discount_percentage = EXCLUDED.discount_percentage,
            rating = EXCLUDED.rating,
            stock = EXCLUDED.stock,
            brand = EXCLUDED.brand,
            discounted_price = EXCLUDED.discounted_price,
            stock_status = EXCLUDED.stock_status,
            updated_at = CURRENT_TIMESTAMP
    """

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
        cursor.executemany(insert_query, records)
        connection.commit()
        cursor.close()

        logging.info("Successfully loaded %s products", len(records))

    except Exception:
        if connection:
            connection.rollback()

        logging.exception("Product loading failed")
        raise

    finally:
        if connection:
            connection.close()


if __name__ == "__main__":
    load_products()