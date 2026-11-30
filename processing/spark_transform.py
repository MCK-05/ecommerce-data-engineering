import logging
import os
import shutil
from pathlib import Path

from pyspark.sql import functions as F

from processing.spark_session import get_spark_session


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

RAW_FILE = "data/raw/products.json"

OUTPUT_DIR = Path(
    os.getenv("SPARK_OUTPUT_DIR", "data/processed/spark")
)
PRODUCT_OUTPUT = OUTPUT_DIR / "products"
CATEGORY_OUTPUT = OUTPUT_DIR / "category_analytics"


def validate_spark_products(df):
    """
    Validate transformed product data before writing outputs.
    Raises ValueError if any data quality rule fails.
    """

    logging.info("Starting Spark data quality checks")

    # Check required fields and invalid values in one aggregation.
    metrics = df.agg(
        F.count("*").alias("total_records"),

        F.sum(
            F.when(
                F.col("product_id").isNull() |
                F.col("product_name").isNull() |
                F.col("category").isNull() |
                F.col("price").isNull() |
                F.col("discount_percentage").isNull() |
                F.col("rating").isNull() |
                F.col("stock").isNull(),
                1
            ).otherwise(0)
        ).alias("missing_values"),

        F.sum(
            F.when(F.col("price") <= 0, 1).otherwise(0)
        ).alias("invalid_prices"),

        F.sum(
            F.when(F.col("stock") < 0, 1).otherwise(0)
        ).alias("invalid_stock"),

        F.sum(
            F.when(
                (F.col("discount_percentage") < 0) |
                (F.col("discount_percentage") > 100),
                1
            ).otherwise(0)
        ).alias("invalid_discounts"),

        F.sum(
            F.when(
                (F.col("rating") < 0) |
                (F.col("rating") > 5),
                1
            ).otherwise(0)
        ).alias("invalid_ratings"),

        F.sum(
            F.when(
                F.abs(
                    F.col("discounted_price") -
                    F.round(
                        F.col("price") *
                        (1 - F.col("discount_percentage") / 100),
                        2
                    )
                ) > 0.01,
                1
            ).otherwise(0)
        ).alias("incorrect_discounted_prices")
    ).first()

    # Check for duplicate product IDs.
    duplicate_ids = (
        df.groupBy("product_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    logging.info("Spark data quality results:")
    logging.info("Total records: %s", metrics["total_records"])
    logging.info("Missing values: %s", metrics["missing_values"])
    logging.info("Duplicate product IDs: %s", duplicate_ids)
    logging.info("Invalid prices: %s", metrics["invalid_prices"])
    logging.info("Invalid stock values: %s", metrics["invalid_stock"])
    logging.info("Invalid discounts: %s", metrics["invalid_discounts"])
    logging.info("Invalid ratings: %s", metrics["invalid_ratings"])
    logging.info(
        "Incorrect discounted prices: %s",
        metrics["incorrect_discounted_prices"]
    )

    # Collect validation failures.
    errors = []

    if metrics["total_records"] == 0:
        errors.append("Dataset is empty")

    if metrics["missing_values"] > 0:
        errors.append("Required fields contain missing values")

    if duplicate_ids > 0:
        errors.append("Duplicate product IDs found")

    if metrics["invalid_prices"] > 0:
        errors.append("Invalid product prices found")

    if metrics["invalid_stock"] > 0:
        errors.append("Negative stock values found")

    if metrics["invalid_discounts"] > 0:
        errors.append("Discount percentages outside 0-100")

    if metrics["invalid_ratings"] > 0:
        errors.append("Ratings outside 0-5")

    if metrics["incorrect_discounted_prices"] > 0:
        errors.append("Incorrect discounted prices found")

    if errors:
        raise ValueError(
            "Spark data quality validation failed: " +
            "; ".join(errors)
        )

    logging.info("Spark data quality validation passed")
    return metrics["total_records"]


def transform_products_with_spark():

    spark = get_spark_session("EcommerceProductTransformation")

    try:
        logging.info("Starting PySpark product transformation")

        # Step 1: Read raw JSON data.
        df = (
        spark.read
        .option("multiLine", "true")
        .json(RAW_FILE)
        )

        logging.info("Raw record count: %s", df.count())

        # Step 2: Select required columns.
        df = df.select(
            "id",
            "title",
            "category",
            "price",
            "discountPercentage",
            "rating",
            "stock",
            "brand"
        )

        # Step 3: Rename columns.
        df = df.withColumnRenamed("id", "product_id") \
               .withColumnRenamed("title", "product_name") \
               .withColumnRenamed(
                   "discountPercentage",
                   "discount_percentage"
               )

        # Step 4: Replace missing brands.
        df = df.withColumn(
            "brand",
            F.coalesce(F.col("brand"), F.lit("Unknown"))
        )

        # Step 5: Calculate discounted price.
        df = df.withColumn(
            "discounted_price",
            F.round(
                F.col("price") *
                (1 - F.col("discount_percentage") / 100),
                2
            )
        )

        # Step 6: Categorize inventory status.
        df = df.withColumn(
            "stock_status",
            F.when(F.col("stock") > 0, "In Stock")
             .otherwise("Out of Stock")
        )
                # Step 7: Validate transformed data.
        validated_records = validate_spark_products(df)

        logging.info(
            "Validated records: %s",
            validated_records
        )

        # Step 7: Calculate category-level analytics.
        category_df = (
            df.groupBy("category")
            .agg(
                F.count("*").alias("total_products"),
                F.round(F.avg("price"), 2).alias("average_price"),
                F.round(F.avg("rating"), 2).alias("average_rating"),
                F.sum("stock").alias("total_stock")
            )
            .orderBy("category")
        )

        
        # Step 8: Save processed datasets.

        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

        # Remove previous outputs before writing fresh datasets.
        for output_path in [PRODUCT_OUTPUT, CATEGORY_OUTPUT]:
            if output_path.exists():
                shutil.rmtree(output_path)

            if output_path.exists():
                raise RuntimeError(
                    f"Could not remove previous Spark output: {output_path}"
                )

        # Write fresh product data.
        df.write.option(
            "header", True
        ).csv(str(PRODUCT_OUTPUT))

        # Write fresh category analytics.
        category_df.write.option(
            "header", True
        ).csv(str(CATEGORY_OUTPUT))

        logging.info("Spark product transformation completed")
        logging.info("Processed records: %s", df.count())

        print("\nPRODUCT DATA PREVIEW")
        df.show(5, truncate=False)

        print("\nCATEGORY ANALYTICS")
        category_df.show(truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    transform_products_with_spark()
