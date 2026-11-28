
import logging
import os
import sys

from pyspark.sql import SparkSession


logger = logging.getLogger(__name__)

# Make Spark use the same Python interpreter as this project.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


def get_spark_session(app_name="EcommerceDataEngineering"):

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.memory", "768m")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    logger.info("Spark session initialized successfully")
    logger.info("Spark version: %s", spark.version)
    logger.info("Python executable: %s", sys.executable)

    return spark
