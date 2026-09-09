# Uber-Lite Real-Time Medallion Data Lakehouse

A production-grade, modular streaming platform that ingests real-time driver telemetry and trip event data into a Delta Lake **Medallion Architecture (Bronze $\rightarrow$ Silver $\rightarrow$ Gold)** using **Apache Kafka**, **PySpark Structured Streaming**, and **Delta Lake ACID transactions**.

---

## Architectural Overview

![Architecture Diagram](docs/images/uber-lite-v2.png)

The highlighted core pipeline ingests streaming telemetry, provides schema enforcement, applies spatial-temporal feature engineering, and computes idempotent business marts ready for BI serving and downstream ML fine-tuning:

1. **Telemetry Producer:** Simulates real-time driver event streams by reading Chicago taxi data line-by-line and emitting JSON payloads with ingestion timestamps to Kafka.
2. **Message Broker (Apache Kafka):** Provides distributed message buffering, decoupling ingestion from analytical workloads.
3. **Bronze Layer (Raw Ingestion):** Consumes streaming Kafka records using PySpark Structured Streaming and appends raw strings into an append-only Delta Lake table partitioned by system ingestion time.
4. **Silver Layer (Cleaned & Enriched):** Streams continuously from Bronze using Delta Lake change feeds, enforces strong typing, cleans monetary symbols, derives analytical features (such as `speed_mph` and weekend flags), validates Chicago geospatial coordinate boundaries, and deduplicates records using event-time watermarking.
5. **Gold Layer (Analytics Marts):** Executes incremental, idempotent batch aggregations via Delta Lake `MERGE` (upsert) operations to serve query-ready data models for business intelligence.

---

## Medallion Data Lake Layers

| Layer | Storage Path | Processing Engine | Schema / Content |
| :--- | :--- | :--- | :--- |
| **Bronze** | `data_lake/bronze/taxi_trips` | Spark Structured Streaming (Append) | Raw un-casted string records, Kafka ingestion metadata, partitioned by `ingestion_year/month/day`. |
| **Silver** | `data_lake/silver/taxi_trips` | Spark Structured Streaming (Append + Watermark) | Strongly typed timestamps, numeric metrics, derived features (`speed_mph`, `hour_of_day`), partitioned by event time `trip_year/trip_month`. |
| **Gold** | `data_lake/gold/daily_business_metrics`<br>`data_lake/gold/hourly_demand_hotspots` | PySpark Batch (`MERGE` Upsert) | Aggregated business KPIs (daily company revenues, tip percentages) and geospatial corridor demand models. |

---

## Project Structure

```text
uber-lite/
├── checkpoints/                        # Streaming offsets and commit metadata
│   ├── bronze/taxi_trips/
│   └── silver/taxi_trips/
├── data_lake/                          # Local ACID Delta Lake storage
│   ├── bronze/taxi_trips/              # Ingestion-partitioned raw data
│   ├── silver/taxi_trips/              # Event-partitioned curated records
│   └── gold/                           # Business-level aggregated marts
│       ├── daily_business_metrics/
│       └── hourly_demand_hotspots/
├── docs/
│   └── images/
│       └── uber-lite-v2.png            # Architecture diagram image
├── src/
│   └── uber_lite/
│       ├── common/
│       │   ├── config.py               # Centralized path and storage configs
│       │   └── spark_session.py        # SparkSession factory with Delta extensions
│       ├── jobs/
│       │   ├── bronze_ingest_job.py    # Kafka-to-Bronze streaming consumer
│       │   ├── silver_transform_job.py # Bronze-to-Silver streaming ETL
│       │   └── gold_analytics_job.py   # Silver-to-Gold idempotent batch upserts
│       ├── schemas/
│       │   └── silver_schema.py        # Silver schema contract & spatial bounds
│       └── transformations/
│           ├── silver_transforms.py    # Pure functions for cleansing & feature engineering
│           └── gold_transforms.py      # Pure aggregation functions for Gold marts
├── tests/
│   ├── conftest.py                     # Shared SparkSession fixtures
│   └── test_silver_transforms.py       # Unit tests for data quality & transforms
├── utils/
│   ├── inspect_gold.py                 # Gold table inspection script
│   └── verify_bronze_silver.py         # Table reconciliation & data quality auditor
├── producer.py                         # Telemetry event stream simulator
├── pyproject.toml                      # Poetry project definitions & dependencies
└── README.md
```

---

## Prerequisites

* **Operating System:** Linux or WSL2 (Ubuntu 22.04+)
* **Java:** OpenJDK 8, 11, or 17
* **Python:** 3.10 – 3.12
* **PySpark:** 3.5.x (with matching Delta Lake 3.2.0 & Kafka connectors for Scala 2.12)
* **Package Manager:** Poetry 1.8+
* **Docker:** Docker Compose (for Kafka cluster)

---

## Setup & Quickstart

### 1. Clone Repository & Install Dependencies

```bash
git clone [https://github.com/](https://github.com/)<your-username>/uber-lite.git
cd uber-lite
poetry install
```

### 2. Start Kafka Infrastructure

Start the local Kafka message broker and Zookeeper instances:

```bash
docker compose -f kafka-stack-docker-compose/docker-compose.yml up -d
```

### 3. Run the Medallion Pipeline

Run each component in separate terminal sessions from the project root:

**Terminal 1 — Start Driver Telemetry Stream**
```bash
poetry run python producer.py
```

**Terminal 2 — Start Bronze Streaming Ingestion**
```bash
PYTHONPATH=src poetry run python src/uber_lite/jobs/bronze_ingest_job.py
```

**Terminal 3 — Start Silver Streaming ETL**
```bash
PYTHONPATH=src poetry run python src/uber_lite/jobs/silver_transform_job.py
```

**Terminal 4 — Run Gold Analytics Aggregation (Batch / Scheduled)**
```bash
PYTHONPATH=src poetry run python src/uber_lite/jobs/gold_analytics_job.py
```

---

## Verification & Data Observability

### Reconcile Ingestion Across Layers
Run the automated reconciliation tool to verify that all valid Bronze records were processed into Silver:

```bash
PYTHONPATH=src poetry run python utils/verify_bronze_silver.py
```

### Inspect Gold Business Marts
Review computed KPIs and demand corridors:

```bash
PYTHONPATH=src poetry run python utils/inspect_gold.py
```

---

## Downstream Integrations

* **Power BI & BI Dashboards:** Connect directly to Gold Delta tables via the **DuckDB ODBC Driver** (`delta_scan`) or the Power BI Python connector for DirectQuery reporting without requiring cloud data warehouses.
* **Real-Time ML Inference & Alerting (Roadmap):** Silver streaming events feed downstream anomaly detection (speeding and collision alerts) and real-time dynamic pricing inference.
* **Overnight Model Retraining (Roadmap):** Gold aggregated performance marts serve as pre-computed features for offline model optimization and ETA prediction fine-tuning.

---

## Testing & Quality Control

Execute the test suite and code quality linters:

```bash
# Run PySpark unit tests
poetry run pytest

# Check code formatting and linting
poetry run black --check .
poetry run ruff check .
```
