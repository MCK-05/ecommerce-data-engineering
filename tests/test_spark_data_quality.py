
import pytest

from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType
)

from processing.spark_session import get_spark_session
from processing.spark_transform import validate_spark_products


@pytest.fixture(scope="module")
def spark():
    """Create one Spark session for all data quality tests."""
    session = get_spark_session("SparkDataQualityTests")
    yield session
    session.stop()


@pytest.fixture
def valid_product_data(spark):
    """Create a valid sample product DataFrame."""

    schema = StructType([
        StructField("product_id", IntegerType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("discount_percentage", DoubleType(), True),
        StructField("rating", DoubleType(), True),
        StructField("stock", IntegerType(), True),
        StructField("brand", StringType(), True),
        StructField("discounted_price", DoubleType(), True),
        StructField("stock_status", StringType(), True)
    ])

    records = [
        (1, "Test Product", "beauty", 100.0, 10.0,
         4.5, 50, "Test Brand", 90.0, "In Stock")
    ]

    return spark.createDataFrame(records, schema)


def test_valid_product_data_passes(spark, valid_product_data):
    """Valid records should pass all quality checks."""

    result = validate_spark_products(valid_product_data)

    assert result == 1


def test_duplicate_product_ids_are_rejected(
    spark, valid_product_data
):
    """Duplicate product IDs should fail validation."""

    duplicate_data = valid_product_data.union(
        valid_product_data
    )

    with pytest.raises(ValueError, match="Duplicate product IDs"):
        validate_spark_products(duplicate_data)


def test_missing_required_values_are_rejected(
    spark, valid_product_data
):
    """Missing required fields should fail validation."""

    invalid_data = valid_product_data.withColumn(
        "product_name",
        valid_product_data["product_name"]
    )

    from pyspark.sql import functions as F

    invalid_data = invalid_data.withColumn(
        "product_name",
        F.lit(None).cast("string")
    )

    with pytest.raises(ValueError, match="missing values"):
        validate_spark_products(invalid_data)


def test_invalid_prices_are_rejected(
    spark, valid_product_data
):
    """Zero or negative prices should fail validation."""

    from pyspark.sql import functions as F

    invalid_data = valid_product_data.withColumn(
        "price",
        F.lit(-10.0)
    )

    with pytest.raises(ValueError, match="Invalid product prices"):
        validate_spark_products(invalid_data)
