
import os
import logging

import pg8000
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger(__name__)


def get_db_connection():
    return pg8000.connect(
        host=os.getenv("DATABASE_HOST", "127.0.0.1"),
        port=int(os.getenv("DATABASE_PORT", "5433")),
        database=os.getenv("DATABASE_NAME", "ecommerce_db"),
        user=os.getenv("DATABASE_USER", "ecommerce_user"),
        password=os.getenv("DATABASE_PASSWORD", "ecommerce_pass")
    )


def start_pipeline_run(pipeline_name):
    connection = None

    try:
        connection = get_db_connection()
        cursor = connection.cursor()

        cursor.execute(
            """
            INSERT INTO pipeline_runs (
                pipeline_name,
                status,
                started_at
            )
            VALUES (%s, %s, CURRENT_TIMESTAMP)
            RETURNING run_id
            """,
            (pipeline_name, "RUNNING")
        )

        run_id = cursor.fetchone()[0]

        connection.commit()
        cursor.close()

        logger.info("Pipeline run started. Run ID: %s", run_id)

        return run_id

    except Exception:
        if connection:
            connection.rollback()

        logger.exception("Failed to record pipeline start")
        raise

    finally:
        if connection:
            connection.close()

def finish_pipeline_run(
    run_id,
    status,
    records_processed=0,
    error_message=None
):
    connection = None

    try:
        connection = get_db_connection()
        cursor = connection.cursor()

        cursor.execute(
            """
            UPDATE pipeline_runs
            SET
                status = %s,
                records_processed = %s,
                completed_at = CURRENT_TIMESTAMP,
                error_message = %s
            WHERE run_id = %s
            """,
            (
                status,
                records_processed,
                error_message,
                run_id
            )
        )

        connection.commit()
        cursor.close()

        logger.info(
            "Pipeline run %s updated with status: %s",
            run_id,
            status
        )

    except Exception:
        if connection:
            connection.rollback()

        logger.exception("Failed to update pipeline run")
        raise

    finally:
        if connection:
            connection.close()
