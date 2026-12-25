# Real-Time Aviation Data Pipeline

An end-to-end real-time data engineering pipeline that ingests aviation data, processes streaming records, and transforms them into analytics-ready datasets.

The pipeline uses **Apache Kafka** for data ingestion, **Apache Spark** for stream processing, and **Apache Iceberg** for managing lakehouse tables stored in **MinIO**. Data transformations are handled by **dbt**, queried through **Trino**, and orchestrated using **Apache Airflow**.

The entire infrastructure runs through Docker Compose.

## Architecture & Data Flow

![Architecture and Data Flow](docs/data_flow_and_architecture_diagram.drawio.png)

### Pipeline Overview

1. **Data Ingestion** – Python producer retrieves aviation data and publishes records to Kafka.
2. **Data Landing** – Kafka Connect writes incoming records to MinIO in Parquet format.
3. **Stream Processing** – Apache Spark processes incoming data, performs data validation, and separates clean and rejected records.
4. **Data Lakehouse** – Apache Iceberg manages the Silver and Dirty datasets stored in MinIO.
5. **Data Transformation** – dbt transforms validated datasets into analytics-ready Gold models.
6. **Query & Analytics** – Trino provides SQL access to the Iceberg tables.
7. **Orchestration** – Airflow coordinates pipeline execution, monitoring, and recovery workflows.

## Technology Stack

| Category | Technology | Purpose |
|---|---|---|
| Programming | Python | Data ingestion and processing logic |
| Message Broker | Apache Kafka | Real-time event streaming |
| Data Integration | Kafka Connect | Kafka-to-storage ingestion |
| Processing Engine | Apache Spark | Stream processing and data quality |
| Object Storage | MinIO | Data lake storage |
| Table Format | Apache Iceberg | Lakehouse table management |
| Catalog | Project Nessie | Iceberg catalog and version management |
| Transformation | dbt | SQL-based data modeling |
| Query Engine | Trino | Distributed SQL queries |
| Orchestration | Apache Airflow | Workflow scheduling and monitoring |
| Infrastructure | Docker Compose | Containerized environment |
| SQL Client | DBeaver | Database exploration and validation |

## Data Lakehouse Architecture

The pipeline organizes data into the following logical layers:

| Layer | Description |
|---|---|
| Raw / Landing | Original ingested records stored in Parquet format |
| Silver | Validated, cleaned, and deduplicated aviation records |
| Dirty | Invalid, rejected, and duplicate records retained for inspection |
| Gold | Analytics-ready datasets generated through dbt |

## Repository Structure

```text
realtime-aviation-pipeline/
│
├── dags/
│   ├── Dag_Stream.py
│   ├── gold_dbt_pipeline.py
│   └── opensky_clean_dirty_data.py
│
├── Etl/
│   ├── Etl_stream.py
│   └── kafka_producer.py
│
├── dbt-profiles/
│   └── profiles.yml.example
│
├── dbt-projects/
│   └── opensky_dbt/
│       ├── models/
│       │   └── gold/
│       │       ├── dim_aircraft.sql
│       │       ├── dim_flight_date.sql
│       │       ├── fact_flights.sql
│       │       └── sources.yml
│       └── dbt_project.yml
│
├── docker/
│   ├── Dockerfile
│   ├── Dockerfile.kafka-connect
│   ├── Dockerfile.kafka-producer
│   ├── Dockerfile.spark
│   ├── docker-compose.yaml
│   │
│   ├── hive-metastore/
│   │   └── conf/
│   │       └── hive-site.xml
│   │
│   ├── kafka-connect/
│   │   └── opensky-s3-sink.json
│   │
│   └── trino/
│       └── etc/
│           ├── catalog/
│           │   ├── hive.properties
│           │   └── iceberg.properties
│           ├── config.properties
│           ├── jvm.config
│           └── node.properties
│
├── docs/
│   ├── screenshots/
│   │   ├── airflow-dag-graph.png
│   │   ├── airflow-logs.png
│   │   ├── dbeaver-fact.png
│   │   ├── dbeaver-snapshots.png
│   │   ├── minio-dirty.png
│   │   ├── minio-gold.png
│   │   └── trino-plan.png
│   │
│   └── data_flow_and_architecture_diagram.drawio.png
│
├── .env.example
├── .gitignore
└── README.md
```

## Getting Started

### Prerequisites

- Docker Desktop
- Docker Compose
- Git

### Setup

**1. Clone the repository**

```bash
git clone https://github.com/Pandakan-glitch/realtime-aviation-pipeline.git
cd realtime-aviation-pipeline
```

**2. Configure environment variables**

Copy `.env.example` to `.env`:

```bash
# Linux / macOS / Git Bash
cp .env.example .env
```
```bash
# Windows PowerShell
Copy-Item .env.example .env
```
**3. Configure dbt**
Copy the example dbt profile configuration to profiles.yml:
```bash
# Linux / macOS / Git Bash
cp dbt-profiles/profiles.yml.example dbt-profiles/profiles.yml
```
```bash
# Windows PowerShell
Copy-Item dbt-profiles\profiles.yml.example dbt-profiles\profiles.yml
```
**4. Build and start the infrastructure**

```bash
docker compose up -d --build
```

All configured services, including the Kafka producer, Kafka Connect, Spark, Airflow, MinIO, and Trino, are managed through Docker Compose.

The producer starts automatically as part of the infrastructure deployment.

## Pipeline Screenshots

### Airflow – DAG Execution

![Airflow DAG Graph](docs/screenshots/airflow-dag-graph.png)

### Airflow – Execution Logs

![Airflow Logs](docs/screenshots/airflow-logs.png)

### MinIO – Dirty Data Layer

![MinIO Dirty](docs/screenshots/minio-dirty.png)

### MinIO – Gold Data Layer

![MinIO Gold](docs/screenshots/minio-gold.png)

### Trino – Query Execution Plan

![Trino Query Plan](docs/screenshots/trino-plan.png)

### DBeaver – Gold Fact Table

![Gold Fact Table](docs/screenshots/dbeaver-fact.png)

### Apache Iceberg – Snapshot History

![Iceberg Snapshots](docs/screenshots/dbeaver-snapshots.png)

## Engineering Challenges & Learnings

Some of the engineering challenges addressed during development include:

- **Streaming reliability:** Implementing ingestion monitoring and recovery workflows to handle interruptions in data collection.
- **Data quality management:** Separating invalid records from clean datasets instead of silently discarding problematic data.
- **Duplicate handling:** Implementing record hashing and deduplication to prevent duplicate records from entering downstream datasets.
- **Lakehouse management:** Working with Apache Iceberg tables, metadata, snapshots, and object storage.
- **Resource optimization:** Configuring Spark execution resources to operate within the available local development environment.
- **Workflow orchestration:** Coordinating ingestion, processing, validation, and downstream transformations through Airflow.

## Author

**John Michael C. Pascua**

Aspiring Data Engineer

- GitHub: [Pandakan-glitch](https://github.com/Pandakan-glitch)
- Portfolio: [Personal Portfolio](YOUR_PORTFOLIO_URL)
- LinkedIn: [LinkedIn Profile](YOUR_LINKEDIN_URL)
