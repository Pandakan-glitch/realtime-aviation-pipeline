# Real-Time Aviation Data Pipeline

An end-to-end data engineering project that streams flight data through Kafka, processes it with Spark, stores it as Apache Iceberg tables in MinIO, models it with dbt, and queries it through Trino. Airflow handles orchestration and Docker Compose runs the services.

## Architecture

![Architecture](docs/data_flow_and_architecture_diagram.drawio.png)

## Data Flow

![Data Flow](docs/data-flow.png)

1. **Ingest:** `producer/kafka_producer.py` reads flight data from [data source] and publishes it to the Kafka topic `[topic name]`.
2. **Process:** `spark/Etl_stream.py` consumes the topic, then cleans and validates the records.
3. **Store:** Results are written to Apache Iceberg tables in MinIO. Invalid records go to [dirty bucket/path] and curated data to [gold bucket/path].
4. **Model:** dbt builds fact tables and snapshots.
5. **Query:** Trino queries the data, explored here with DBeaver.
6. **Orchestrate:** Airflow DAGs schedule and monitor the jobs.

## Tech Stack

| Layer | Tool |
|---|---|
| Language | Python |
| Streaming | Apache Kafka |
| Processing | Apache Spark |
| Storage | MinIO |
| Table format | Apache Iceberg |
| Transformation | dbt |
| Query engine | Trino |
| Orchestration | Apache Airflow |
| Infrastructure | Docker Compose |
| Database client | DBeaver |

## Repository Structure

```
realtime-aviation-pipeline/
├── dags/           # Airflow DAGs
├── producer/       # Kafka producer
├── spark/          # Spark ETL job
├── dbt-project/    # dbt models and config
├── docker/         # Dockerfile, Compose file, sample configs
├── docs/           # Diagrams and screenshots
├── .gitignore
└── README.md
```

## Getting Started

### Prerequisites

- Docker and Docker Compose
- Python [version]
- [API key for the data source, if required]

### Setup

1. Clone the repository:
   ```bash
   git clone https://github.com/[username]/realtime-aviation-pipeline.git
   cd realtime-aviation-pipeline
   ```
2. Copy `dbt-project/profiles.yml.example` to `dbt-project/profiles.yml` and fill in your own values.
3. Start the services:
   ```bash
   docker compose -f docker/docker-compose.yaml up -d --build
   ```
4. Install the producer dependencies and run it:
   ```bash
   pip install -r producer/requirements.txt
   python producer/kafka_producer.py
   ```
5. Open the Airflow UI at `http://localhost:[port]` and enable the DAGs.

## Screenshots

### Airflow DAG Graph
![Airflow DAG Graph](docs/screenshots/airflow-dag-graph.png)

### Airflow Logs
![Airflow Logs](docs/screenshots/airflow-logs.png)

### MinIO: Dirty Data
![MinIO Dirty](docs/screenshots/minio-dirty.png)

### MinIO: Gold Layer
![MinIO Gold](docs/screenshots/minio-gold.png)

### Trino Query Plan
![Trino Plan](docs/screenshots/trino-plan.png)

### Fact Table
![Fact Table](docs/screenshots/dbeaver-fact.png)

### Snapshots
![Snapshots](docs/screenshots/dbeaver-snapshots.png)

## Challenges and Learnings

- [A problem you hit and how you solved it]
- [Something you learned]

## Author

[Your name]
