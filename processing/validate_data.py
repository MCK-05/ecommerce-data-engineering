
import json
import logging
from pathlib import Path


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

RAW_FILE = Path("data/raw/products.json")


def validate_products():

    logging.info("Starting product data validation")

    # Load raw JSON data
    with open(RAW_FILE, "r", encoding="utf-8") as file:
        products = json.load(file)

    errors = []
    product_ids = set()

    for product in products:

        product_id = product.get("id")
        title = product.get("title")
        price = product.get("price")
        category = product.get("category")
        stock = product.get("stock")

        # Check missing ID
        if product_id is None:
            errors.append("Product has missing ID")

        # Check duplicate IDs
        elif product_id in product_ids:
            errors.append(f"Duplicate product ID: {product_id}")

        else:
            product_ids.add(product_id)

        # Check missing title
        if not title:
            errors.append(f"Product {product_id}: Missing title")

        # Check invalid price
        if not isinstance(price, (int, float)) or price < 0:
            errors.append(f"Product {product_id}: Invalid price")

        # Check missing category
        if not category:
            errors.append(f"Product {product_id}: Missing category")

        # Check invalid stock
        if not isinstance(stock, int) or stock < 0:
            errors.append(f"Product {product_id}: Invalid stock")

    # Print validation summary
    logging.info("Total products checked: %s", len(products))
    logging.info("Unique product IDs: %s", len(product_ids))
    logging.info("Total validation errors: %s", len(errors))

    if errors:
        for error in errors:
            logging.error(error)

        raise ValueError("Data validation failed")

    logging.info("Data validation successful!")

    return products


if __name__ == "__main__":
    validate_products()
