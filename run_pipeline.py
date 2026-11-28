
import logging

from ingestion.api_extractor import extract_products
from processing.validate_data import validate_products
from processing.transform_data import transform_products
from processing.spark_transform import transform_products_with_spark
from database.load_products import load_products
from database.pipeline_logger import (
    start_pipeline_run,
    finish_pipeline_run
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


def run_pipeline():
    pipeline_name = "ecommerce_etl_pipeline"

    logging.info("=" * 50)
    logging.info("ECOMMERCE ETL PIPELINE STARTED")
    logging.info("=" * 50)

    run_id = start_pipeline_run(pipeline_name)

    try:
        logging.info("STEP 1: Extracting data")
        extract_products()

        logging.info("STEP 2: Validating data")
        products = validate_products()

        logging.info("STEP 3: Transforming data with Pandas")
        transform_products()

        logging.info("STEP 4: Processing data with PySpark")
        transform_products_with_spark()

        logging.info("STEP 5: Loading data into PostgreSQL")
        load_products()

        records_processed = len(products)

        finish_pipeline_run(
            run_id,
            "SUCCESS",
            records_processed
        )

        logging.info("=" * 50)
        logging.info("ETL PIPELINE COMPLETED SUCCESSFULLY")
        logging.info("=" * 50)

    except Exception as error:
        finish_pipeline_run(
            run_id,
            "FAILED",
            0,
            str(error)
        )

        logging.exception("ETL PIPELINE FAILED")
        raise


if __name__ == "__main__":
    run_pipeline()
