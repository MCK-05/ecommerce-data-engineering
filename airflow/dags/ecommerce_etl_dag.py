from datetime import timedelta
import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}
with DAG(
    dag_id="ecommerce_batch_etl",
    description="Daily e-commerce batch ETL using Python, Pandas, PySpark and PostgreSQL",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 11, 27, tz="Asia/Kolkata"),
    schedule="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    tags=["ecommerce", "etl", "pyspark"],
) as dag:
    run_ecommerce_pipeline = BashOperator(
    task_id="run_ecommerce_pipeline",
    bash_command="cd /opt/airflow/project && python run_pipeline.py",
    env={
        "SPARK_OUTPUT_DIR": "/tmp/ecommerce_spark_output"
    },
    append_env=True,
    execution_timeout=timedelta(minutes=50),
    )
