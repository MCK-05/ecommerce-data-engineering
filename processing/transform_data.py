
import logging
from pathlib import Path

import pandas as pd


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

RAW_FILE = Path("data/raw/products.json")
OUTPUT_DIR = Path("data/processed")
OUTPUT_FILE = OUTPUT_DIR / "products.csv"


def transform_products():

    logging.info("Starting product transformation")

    # Load raw JSON into a Pandas DataFrame
    df = pd.read_json(RAW_FILE)

    logging.info("Raw dataset shape: %s", df.shape)

    # Select relevant columns for analytics
    df = df[
        [
            "id",
            "title",
            "category",
            "price",
            "discountPercentage",
            "rating",
            "stock",
            "brand"
        ]
    ].copy()

    # Rename columns for consistency
    df = df.rename(
        columns={
            "id": "product_id",
            "title": "product_name",
            "discountPercentage": "discount_percentage"
        }
    )

    # Handle missing text values
    df["brand"] = df["brand"].fillna("Unknown")

    # Create additional analytical columns
    df["discounted_price"] = (
        df["price"] * (1 - df["discount_percentage"] / 100)
    ).round(2)

    df["stock_status"] = df["stock"].apply(
        lambda quantity: "In Stock" if quantity > 0 else "Out of Stock"
    )

    # Create output directory
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # Save transformed data in Parquet format
    df.to_csv(OUTPUT_FILE, index=False)

    logging.info("Transformed dataset shape: %s", df.shape)
    logging.info("Processed data saved to %s", OUTPUT_FILE)

    return df


if __name__ == "__main__":
    transform_products()
