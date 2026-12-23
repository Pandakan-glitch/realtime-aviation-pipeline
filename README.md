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
├── dags/               # Airflow DAGs and orchestration
├── producer/           # Python Kafka producer
├── spark/              # Spark streaming and ETL jobs
├── dbt-project/        # dbt models and configuration
├── docker/             # Dockerfiles and Compose configuration
├── docs/               # Architecture diagrams and screenshots
├── .gitignore
└── README.md
```

## Getting Started

### Prerequisites

- Docker Desktop
- Docker Compose
- Python (required version specified in project configuration)
- Aviation data source API access, if required

### Installation

**1. Clone the repository**

```bash
git clone https://github.com/Pandakan-glitch/realtime-aviation-pipeline.git

cd realtime-aviation-pipeline
```

**2. Configure dbt**

Copy the example profile configuration:

```bash
cp dbt-project/profiles.yml.example dbt-project/profiles.yml
```

Update the connection settings according to your local environment.

**3. Start the infrastructure**

```bash
docker compose -f docker/docker-compose.yaml up -d --build
```

**4. Install producer dependencies**

```bash
pip install -r producer/requirements.txt
```

**5. Start the producer**

```bash
python producer/kafka_producer.py
```

**6. Access the services**

Open the corresponding service interfaces using the ports configured in Docker Compose.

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
