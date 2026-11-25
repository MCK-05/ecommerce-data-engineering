
import requests
import json
import logging
from pathlib import Path


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

# External API
API_URL = "https://dummyjson.com/products"

# Output directory
OUTPUT_DIR = Path("data/raw")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


def extract_products():

    try:
        logging.info("Starting product data extraction")

        response = requests.get(
            API_URL,
            params={"limit": 100},
            timeout=30
        )

        # Check whether the API request succeeded
        response.raise_for_status()

        # Convert JSON response into Python dictionary
        data = response.json()

        products = data["products"]

        logging.info(
            "Successfully extracted %s products",
            len(products)
        )

        # Save raw API response
        output_file = OUTPUT_DIR / "products.json"

        with open(output_file, "w", encoding="utf-8") as file:
            json.dump(products, file, indent=4)

        logging.info("Raw data saved to %s", output_file)

        return products

    except requests.RequestException as error:
        logging.error("API extraction failed: %s", error)
        raise

    except (KeyError, ValueError) as error:
        logging.error("Invalid API response: %s", error)
        raise


if __name__ == "__main__":
    extract_products()
