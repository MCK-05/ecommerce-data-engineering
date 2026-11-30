
import logging
import os
from decimal import Decimal
import sys

# Use this project's virtual environment for Spark Python workers.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

import pg8000
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, round as spark_round
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DecimalType,
    TimestampType,
)


load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)

KAFKA_TOPIC = "order_events"

CHECKPOINT_DIR = os.getenv(
    "SPARK_CHECKPOINT_DIR",
    "data/checkpoints/order_events"
)

KAFKA_CONNECTOR = (
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0"
)


# PostgreSQL connection settings
DATABASE_CONFIG = {
    "host": os.getenv("DATABASE_HOST", "127.0.0.1"),
    "port": int(os.getenv("DATABASE_PORT", "5433")),
    "database": os.getenv("DATABASE_NAME", "ecommerce_db"),
    "user": os.getenv("DATABASE_USER", "ecommerce_user"),
    "password": os.getenv("DATABASE_PASSWORD", "ecommerce_pass"),
}


# Expected Kafka JSON event structure
EVENT_SCHEMA = StructType([
    StructField("event_type", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DecimalType(10, 2), True),
    StructField("total_amount", DecimalType(10, 2), True),
    StructField("status", StringType(), True),
    StructField("event_timestamp", TimestampType(), True),
])


def create_spark_session():

    return (
        SparkSession.builder
        .appName("EcommerceKafkaStructuredStreaming")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.memory", "768m")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.jars.packages", KAFKA_CONNECTOR)
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .getOrCreate()
    )

def write_partition_to_postgres(rows):

    connection = None
    cursor = None

    try:
        connection = pg8000.connect(**DATABASE_CONFIG)
        cursor = connection.cursor()

        insert_query = """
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
        """

        for row in rows:
            cursor.execute(
                insert_query,
                (
                    row.order_id,
                    row.event_type,
                    row.customer_id,
                    row.product_id,
                    row.quantity,
                    Decimal(str(row.unit_price)),
                    Decimal(str(row.total_amount)),
                    row.status,
                    row.event_timestamp,
                    row.kafka_partition,
                    row.kafka_offset,
                )
            )

        connection.commit()

    except Exception:
        if connection:
            connection.rollback()
        raise

    finally:
        if cursor:
            cursor.close()

        if connection:
            connection.close()

def write_dlq_partition_to_postgres(rows):

    connection = None
    cursor = None

    try:
        connection = pg8000.connect(**DATABASE_CONFIG)
        cursor = connection.cursor()

        insert_query = """
            INSERT INTO order_events_dlq (
                raw_payload,
                error_reason,
                kafka_partition,
                kafka_offset
            )
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING
        """

        for row in rows:
            cursor.execute(
                insert_query,
                (
                    row.raw_payload,
                    row.error_reason,
                    row.kafka_partition,
                    row.kafka_offset,
                )
            )

        connection.commit()

    except Exception:
        if connection:
            connection.rollback()
        raise

    finally:
        if cursor:
            cursor.close()

        if connection:
            connection.close()

def process_batch(batch_df, batch_id):

    if batch_df.isEmpty():
        logger.info("Batch %s contains no events", batch_id)
        return

    logger.info("Processing Spark micro-batch: %s", batch_id)

    valid_df = batch_df.filter(
        col("error_reason").isNull()
    )

    invalid_df = batch_df.filter(
        col("error_reason").isNotNull()
    )

    valid_count = valid_df.count()
    invalid_count = invalid_df.count()

    if valid_count > 0:
        valid_df.foreachPartition(write_partition_to_postgres)

    if invalid_count > 0:
        invalid_df.foreachPartition(write_dlq_partition_to_postgres)

    logger.info(
        "Batch %s completed: %s valid events, %s rejected events",
        batch_id,
        valid_count,
        invalid_count
    )

def start_streaming():

    spark = create_spark_session()

    spark.sparkContext.setLogLevel("WARN")

    logger.info("Starting Spark Structured Streaming")
    logger.info("Kafka topic: %s", KAFKA_TOPIC)

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", "100")
        .load()
    )

    parsed_df = kafka_df.select(
        col("value").cast("string").alias("raw_payload"),
        from_json(
            col("value").cast("string"),
            EVENT_SCHEMA
        ).alias("event"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset")
    ).select(
        "event.*",
        "raw_payload",
        "kafka_partition",
        "kafka_offset"
    )
    validated_df = parsed_df.withColumn(
        "error_reason",
        F.when(col("order_id").isNull(), "Missing order_id")
        .when(F.trim(col("order_id")) == "", "Empty order_id")
        .when(col("event_type").isNull(), "Missing event_type")
        .when(
            col("event_type") != "ORDER_CREATED",
            "Invalid event_type"
        )
        .when(col("customer_id").isNull(), "Missing customer_id")
        .when(col("customer_id") <= 0, "Invalid customer_id")
        .when(col("product_id").isNull(), "Missing product_id")
        .when(col("product_id") <= 0, "Invalid product_id")
        .when(col("quantity").isNull(), "Missing quantity")
        .when(col("quantity") <= 0, "Invalid quantity")
        .when(col("unit_price").isNull(), "Missing unit_price")
        .when(col("unit_price") < 0, "Invalid unit_price")
        .when(col("total_amount").isNull(), "Missing total_amount")
        .when(col("total_amount") < 0, "Invalid total_amount")
        .when(
            col("total_amount")
            != spark_round(col("quantity") * col("unit_price"), 2),
            "Incorrect total_amount"
        )
        .when(col("status").isNull(), "Missing status")
        .when(F.trim(col("status")) == "", "Empty status")
        .when(col("event_timestamp").isNull(), "Missing event_timestamp")
    )

    valid_df = validated_df.filter(
        col("error_reason").isNull()
    )

    invalid_df = validated_df.filter(
        col("error_reason").isNotNull()
    )

    query = (
        validated_df.writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="10 seconds")
        .start()
    )

    logger.info("Spark streaming query started successfully")

    try:
        query.awaitTermination()

    except KeyboardInterrupt:
        logger.info("Shutdown requested by user")

    finally:
        try:
            if query.isActive:
                query.stop()
                logger.info("Spark streaming query stopped")
        except Exception as error:
            logger.warning(
                "Could not stop Spark streaming query cleanly: %s",
                error
            )

        try:
            spark.stop()
            logger.info("Spark session stopped")
        except Exception as error:
            logger.warning(
                "Could not stop Spark session cleanly: %s",
                error
            )


if __name__ == "__main__":
    start_streaming()
