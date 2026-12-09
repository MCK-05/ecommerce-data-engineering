# Real-Time E-Commerce Data Engineering Platform

An end-to-end data engineering platform demonstrating batch ETL, real-time event streaming, distributed data processing, data quality validation, database integration, and workflow orchestration.

The platform extracts product data from an external REST API, processes it using Python, Pandas, and PySpark, and loads structured records into PostgreSQL. It also processes real-time e-commerce order events using Apache Kafka and Spark Structured Streaming, with invalid events routed to a PostgreSQL Dead Letter Queue (DLQ).


## Live Demo

**Public Dashboard:**  
https://ecommerce-data-engineering-demo.streamlit.app/

**Backend API:**  
https://ecommerce-data-engineering.onrender.com.onrender.com/

**API Documentation:**  
https://ecommerce-data-engineering.onrender.com.onrender.com/docs


## Live Demo Screenshots

### Dashboard Overview – Main View
![E-Commerce Dashboard Overview](screenshots/dashboard_overview.png)

### Dashboard Overview – Additional View
![E-Commerce Dashboard Additional View](screenshots/dashboard_overview_.png)

### Product Search and Filters
![Dashboard Search and Filters](screenshots/dashboard-filters.png)

### FastAPI Backend Documentation
![FastAPI Swagger Documentation](screenshots/fastapi-swagger.png)

### Deployed Architecture

- **Frontend:** Streamlit Community Cloud
- **Backend:** FastAPI hosted on Render
- **Database:** Neon PostgreSQL
- **Data:** 100 product records

The dashboard retrieves product data through the deployed FastAPI backend and supports product search, category filtering, brand filtering, and stock-status filtering.

Apache Airflow orchestrates the batch ETL workflow, while FastAPI provides REST endpoints to access product data.

## Architecture

![E-Commerce Data Engineering Platform Architecture](screenshots/project-architecture.png)

*End-to-end architecture covering batch ETL, real-time streaming, orchestration, and API access.*
### Batch ETL pipeline

```mermaid
flowchart TD
    A[DummyJSON Products API] --> B[Python API Extractor]
    B --> C[Raw JSON Data]
    C --> D[Data Validation]
    D --> E[Pandas Transformation]
    E --> F[PySpark Transformation]
    F --> G[PostgreSQL]
    G --> H[FastAPI REST API]
    I[Apache Airflow] --> J[Scheduled ETL Workflow]
    J --> B
```

### Real-time streaming pipeline

```mermaid
flowchart TD
    A[Order Event Generator] --> B[Apache Kafka]
    B --> C[Spark Structured Streaming]
    C --> D[Event Validation]
    D -->|Valid| E[PostgreSQL Order Events]
    D -->|Invalid| F[PostgreSQL Dead Letter Queue]
```

The project also includes a separate Python Kafka consumer for PostgreSQL ingestion.

## Technology Stack

| Category | Technologies |
|---|---|
| Programming | Python 3.12 |
| API Development | FastAPI, Uvicorn |
| Data Ingestion | REST API, Requests |
| Data Processing | Pandas, PySpark |
| Streaming | Apache Kafka, Spark Structured Streaming |
| Database | PostgreSQL 16 |
| Workflow Orchestration | Apache Airflow 2.10.5 |
| Containers | Docker, Docker Compose |
| Testing | Pytest |
| Database Connectivity | pg8000 |

## Key Features

### 1. Batch ETL Pipeline

- Extracts product data from the DummyJSON REST API.
- Stores raw product records in JSON format.
- Validates product identifiers, names, prices, categories, and stock values.
- Transforms datasets using Pandas.
- Calculates discounted prices and stock availability.
- Performs additional transformations and data quality checks using PySpark.
- Loads processed product records into PostgreSQL.
- Tracks pipeline execution status and processed record counts.

### 2. Real-Time Order Event Streaming

- Generates sample e-commerce order events.
- Publishes JSON events to the Kafka `order_events` topic.
- Uses three Kafka partitions.
- Includes a Python Kafka consumer for PostgreSQL ingestion.
- Implements Spark Structured Streaming as an additional processing approach.
- Validates incoming event fields and business rules.
- Uses idempotent PostgreSQL inserts to prevent duplicate order records.

### 3. Dead Letter Queue (DLQ)

Invalid events are separated from valid events instead of being silently discarded.

The PostgreSQL DLQ stores:

- Original event payload.
- Validation failure reason.
- Kafka partition.
- Kafka offset.
- Event reception timestamp.

A unique constraint on Kafka partition and offset helps prevent duplicate DLQ entries.

The valid-event and invalid-event paths have both been verified through live Kafka-to-Spark-to-PostgreSQL integration testing.

### 4. REST API

The FastAPI application provides:

- Health checks.
- Product retrieval.
- Filtering by category and brand.
- Price-range filtering.
- Sorting.
- Individual product retrieval.
- Pagination and input validation.

Interactive API documentation is available through Swagger UI.

### 5. Workflow Orchestration

Apache Airflow orchestrates the batch ETL workflow through the `ecommerce_batch_etl` DAG.

- Scheduled daily at 6:00 AM IST.
- Executes the complete batch ETL pipeline.
- Includes retry configuration.
- Tracks task execution and pipeline status.
- Uses a custom Airflow Docker image with Java and PySpark dependencies.

## Project Structure

```text
ecommerce-data-engineering/
│
├── airflow/
│   ├── dags/
│   │   └── ecommerce_etl_dag.py
│   └── plugins/
│
├── api/
│   ├── database.py
│   └── main.py
│
├── data/
│   ├── raw/                 # Generated raw datasets
│   └── processed/           # Generated transformed datasets
│
├── database/
│   ├── create_tables.py
│   ├── db_connection.py
│   ├── load_products.py
│   ├── order_event_loader.py
│   ├── pipeline_logger.py
│   └── schema.sql
│
├── ingestion/
│   └── api_extractor.py
│
├── processing/
│   ├── spark_session.py
│   ├── spark_transform.py
│   ├── transform_data.py
│   └── validate_data.py
│
├── streaming/
│   ├── kafka_consumer.py
│   ├── kafka_producer.py
│   ├── order_event_generator.py
│   └── spark_kafka_consumer.py
│
├── tests/
│   ├── test_api.py
│   ├── test_order_event_loader.py
│   ├── test_spark_data_quality.py
│   ├── test_spark_dlq.py
│   ├── test_spark_transform.py
│   └── test_streaming.py
│
├── .env.example
├── .env.airflow.example
├── .gitignore
├── docker-compose.yml
├── Dockerfile.airflow
├── pytest.ini
├── requirements.txt
├── requirements-airflow.txt
├── run_pipeline.py
└── README.md
```

Generated datasets, logs, checkpoints, virtual environments, and local environment files are excluded from Git.

## Prerequisites

Install the following:

- Python 3.12
- Docker Desktop with Docker Compose
- Java 17 for local PySpark execution
- Git

For local PySpark execution on Windows, configure `JAVA_HOME` and the required Hadoop Windows utilities (`winutils.exe` and `hadoop.dll`).

## Installation and Setup

### 1. Clone the repository

```powershell
git clone https://github.com/MCK-05/ecommerce-data-engineering.git
cd ecommerce-data-engineering
```

### 2. Create a Python virtual environment

```powershell
py -3.12 -m venv .venv
.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```powershell
python -m pip install --upgrade pip
pip install -r requirements.txt
```

### 4. Configure environment variables

Create local configuration files from the provided examples:

```powershell
Copy-Item .env.example .env
Copy-Item .env.airflow.example .env.airflow
```

Update `.env` with the PostgreSQL credentials configured in `docker-compose.yml`.

Default local PostgreSQL configuration:

| Setting | Value |
|---|---|
| Host | `localhost` |
| Port | `5433` |
| Database | `ecommerce_db` |
| Username | `ecommerce_user` |
| Password | `ecommerce_pass` |

The `.env.airflow` file contains configuration for Airflow containers. Keep local environment files private and never commit them.

### 5. Start PostgreSQL and Kafka

```powershell
docker compose --env-file .env.airflow up -d postgres kafka
```

Service endpoints:

| Service | Address |
|---|---|
| PostgreSQL | `localhost:5433` |
| Kafka | `localhost:9092` |

PostgreSQL uses a persistent Docker volume. Kafka runs as a single-node KRaft broker with three partitions configured by default.

### 6. Initialize the PostgreSQL schema

Wait until PostgreSQL is healthy, then execute:

```powershell
docker cp database\schema.sql ecommerce_postgres:/tmp/schema.sql

docker exec ecommerce_postgres psql -v ON_ERROR_STOP=1 -U ecommerce_user -d ecommerce_db -f /tmp/schema.sql
```

This creates the project tables, including product, pipeline execution, order event, and DLQ tables.

## Running the Project

### Run the batch ETL pipeline

```powershell
python run_pipeline.py
```

The pipeline executes:

1. External product data extraction.
2. Raw data validation.
3. Pandas transformation.
4. PySpark processing and data quality validation.
5. PostgreSQL loading.
6. Pipeline execution logging.

### Run the FastAPI application

```powershell
python -m uvicorn api.main:app --reload
```

Open the following addresses:

- API: http://localhost:8000
- Swagger UI: http://localhost:8000/docs

### Run the Kafka event generator

```powershell
python -m streaming.order_event_generator
```

### Run the Python Kafka consumer

In a separate terminal:

```powershell
python -m streaming.kafka_consumer
```

The consumer reads order events from Kafka, validates them, and writes valid records to PostgreSQL.

### Run Spark Structured Streaming

Configure Java and Hadoop environment variables for your Windows installation.

Then run:

```powershell
python -m streaming.spark_kafka_consumer
```

Start the Spark consumer before publishing new test events because the streaming query uses `startingOffsets=latest`.

The Spark streaming implementation validates Kafka events and writes valid and rejected events to separate PostgreSQL tables.

**Important:** The Python Kafka consumer and Spark Structured Streaming consumer are separate implementations. Avoid running both as competing processors for the same event stream unless their processing responsibilities and duplicate-handling behavior are intentionally coordinated.

## Running Apache Airflow

Airflow uses a custom Docker image and the `.env.airflow` configuration.

### 1. Create the Airflow metadata role and database

Start PostgreSQL if it is not already running:

```powershell
docker compose --env-file .env.airflow up -d postgres
```

For a fresh PostgreSQL volume, create the Airflow role:

```powershell
docker exec ecommerce_postgres psql -U ecommerce_user -d postgres -c "CREATE ROLE airflow_user WITH LOGIN PASSWORD 'airflow_pass';"
```

Create the metadata database:

```powershell
docker exec ecommerce_postgres createdb -U ecommerce_user -O airflow_user airflow
```

These commands are one-time initialization steps. Skip them if the role and database already exist.

### 2. Build the Airflow image

```powershell
docker compose --env-file .env.airflow build airflow-init
```

### 3. Initialize the Airflow metadata database

```powershell
docker compose --env-file .env.airflow run --rm airflow-init airflow db migrate
```

### 4. Start Airflow

```powershell
docker compose --env-file .env.airflow up -d airflow-webserver airflow-scheduler
```

Open the Airflow interface:

http://localhost:8080

Log in using the username and password configured by
`_AIRFLOW_WWW_USER_USERNAME` and `_AIRFLOW_WWW_USER_PASSWORD`
in `.env.airflow`.

The DAG `ecommerce_batch_etl` should appear in the DAG list. The configured schedule is daily at 6:00 AM IST.

Airflow requires additional memory. On systems with limited RAM, stop the Airflow services when they are not needed:

```powershell
docker compose --env-file .env.airflow stop airflow-webserver airflow-scheduler
```

## Testing

Run the complete test suite:

```powershell
python -m pytest -v
```

Run individual test modules:

```powershell
python -m pytest tests/test_api.py -v
python -m pytest tests/test_streaming.py -v
python -m pytest tests/test_order_event_loader.py -v
python -m pytest tests/test_spark_data_quality.py -v
python -m pytest tests/test_spark_transform.py -v
python -m pytest tests/test_spark_dlq.py -v
```

### Latest verification results

**28 tests passed.**

The test suite covers:

- FastAPI endpoints, filtering, sorting, and input validation.
- Streaming event validation.
- PostgreSQL order event loading and duplicate handling.
- PySpark transformation and data quality checks.
- DLQ database insertion and duplicate handling.

The live streaming integration was also verified with one valid and one intentionally invalid event. The valid event reached the order events table, while the invalid event was recorded in the DLQ with its validation reason and Kafka metadata.

## Data Quality and Reliability

The platform incorporates several practical data engineering practices:

- Input validation before transformation.
- Duplicate record detection.
- Business-rule validation.
- Idempotent PostgreSQL inserts.
- Kafka partition and offset tracking.
- Dead Letter Queue handling.
- Pipeline execution logging.
- Spark checkpointing for streaming progress.
- Automated tests for important processing components.

## Design Decisions and Limitations

- Kafka runs as a single broker with three partitions and replication factor 1. This is suitable for local development and demonstration, not high availability.
- PostgreSQL data is persisted using Docker volumes.
- The Python Kafka consumer and Spark Structured Streaming implementation are separate processing approaches.
- Spark Structured Streaming uses checkpointing to maintain processing progress.
- Local Windows Spark execution requires Java and Hadoop native utilities.
- Airflow, Spark, Kafka, and PostgreSQL are configured for local development rather than production-scale deployment.
- Production deployment would require stronger monitoring, security, resource management, fault tolerance, and infrastructure automation.

## Future Improvements

- Add monitoring and alerting for pipeline failures.
- Introduce cloud object storage for raw and processed datasets.
- Implement CI/CD using GitHub Actions.
- Add dashboards for batch and streaming pipeline metrics.
- Improve deployment scalability and fault tolerance.
- Extend integration testing for streaming recovery and failure scenarios.

## Author

**Kaviya M C**

GitHub: https://github.com/MCK-05

---

This project demonstrates practical implementation of batch ETL, real-time streaming, distributed data processing, data quality validation, database integration, REST API development, and workflow orchestration using modern data engineering technologies.