# Uber-Lite

Uber-Lite is a small streaming data-engineering project that turns Chicago taxi
trip records into analytics-ready Delta Lake tables. It demonstrates a
Kafka-to-Spark pipeline organized with a Bronze/Silver/Gold medallion
architecture.

## What it does

1. **Produce:** Read taxi-trip rows from a CSV file, add an ingestion timestamp,
   and publish JSON messages to Kafka.
2. **Bronze:** Consume the Kafka topic with Spark Structured Streaming and
   append the raw records to a Delta table.
3. **Silver:** Clean and type the records, derive trip features, filter
   implausible data, deduplicate trips, and write a partitioned Delta table.
4. **Gold:** Aggregate Silver data into daily business metrics and hourly
   demand hotspots.

## Data flow

```text
CSV file
   │
   ▼
Kafka topic: driver_telemetry
   │
   ▼
Bronze Delta table ──► Silver Delta table ──► Gold analytics tables
```

The Silver stage parses trip timestamps and numeric fields, calculates speed
and calendar features, checks coordinate bounds and other quality rules, and
deduplicates by trip ID and start time. Gold contains daily totals by date and
company, plus hourly pickup/drop-off area summaries split by weekday or
weekend.

## Technology

- Python 3.12+
- Apache Kafka
- Apache Spark Structured Streaming (PySpark)
- Delta Lake
- Poetry
- Docker Compose for local Kafka

## Prerequisites

- Python 3.12 or newer
- Poetry 2.x
- Java compatible with your installed PySpark version
- Docker with the Compose plugin
- A Chicago taxi trips CSV whose columns match the fields expected by the
  pipeline

## Getting started

### 1. Install Python dependencies

From the repository root:

```bash
poetry install
```

The source uses a `src/` layout, so set `PYTHONPATH=src` when running a module
from the repository root.

### 2. Start Kafka

The repository includes a Kafka Docker Compose stack. Start its single-broker
configuration:

```bash
docker compose -f kafka-stack-docker-compose/zk-single-kafka-single.yml up -d
```

The application expects Kafka at `localhost:9092`.

### 3. Configure the input CSV

The producer's executable entry point currently uses a local file path. Update
the `DATA_FILE` value at the bottom of
[`taxi_producer.py`](src/uber_lite/producers/taxi_producer.py) to the location
of your CSV before starting the producer.

### 4. Run the pipeline

Start each long-running stage in a separate terminal, from the repository root.
Start Kafka first, then the Bronze consumer, the producer, and the Silver
stream:

```bash
PYTHONPATH=src poetry run python -m uber_lite.jobs.bronze_ingest_job
```

```bash
PYTHONPATH=src poetry run python -m uber_lite.producers.taxi_producer
```

```bash
PYTHONPATH=src poetry run python -m uber_lite.jobs.silver_transform_job
```

Once Silver has data, run the Gold analytics job to calculate or update the
analytics tables:

```bash
PYTHONPATH=src poetry run python -m uber_lite.jobs.gold_analytics_job
```

The Bronze and Silver jobs are streaming processes and continue running until
stopped. Gold is a batch job; run it again when you want to refresh the
aggregates from the current Silver table.

To stop the local Kafka stack:

```bash
docker compose -f kafka-stack-docker-compose/zk-single-kafka-single.yml down
```

## Data and checkpoints

Pipeline output is stored under the repository root:

```text
data_lake/
├── bronze/taxi_trips/
├── silver/taxi_trips/
└── gold/
    ├── dailymetrics/
    └── hourlyhotspots/

checkpoints/
├── bronze/taxi_trips/
└── silver/taxi_trips/
```

Delta Lake data is partitioned by ingestion date in Bronze, trip year and
month in Silver, and the relevant date or time dimensions in Gold. Checkpoints
are required for Spark streaming recovery. These generated directories are
ignored by Git.

## Project layout

```text
src/uber_lite/
├── common/          # Spark session and storage path configuration
├── jobs/            # Bronze ingestion, Silver streaming, and Gold analytics
├── producers/       # CSV-to-Kafka producer and data utility
├── schemas/         # Taxi and Silver table schemas
└── transformations/ # Bronze cleaning and Silver/Gold transformations
```

## Code quality

Run the same formatting and lint checks used by CI:

```bash
poetry run black --check .
poetry run ruff check .
```
