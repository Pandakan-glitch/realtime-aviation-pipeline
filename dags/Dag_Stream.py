from airflow import DAG
from airflow.sensors.time_delta import TimeDeltaSensor
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sensors.python import PythonSensor
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowException
from airflow.models import TaskInstance
from airflow.utils.session import create_session

from datetime import datetime, timedelta, timezone

import requests
import time
import json
import os
import logging


# ==========================================
# CONFIGURATION
# ==========================================

API_STATUS_FILE = "/opt/airflow/Etl/api_status.json"

STATE_FILE = "/opt/opensky-data/opensky_producer_state.json"
# Shared producer log file
PRODUCER_LOG_FILE = "/opt/airflow/Etl/producer.log"
MAX_API_STATUS_AGE = 180
# Separate producer heartbeat
PRODUCER_HEARTBEAT_FILE = "/opt/airflow/Etl/producer_heartbeat.json"

MAX_HEARTBEAT_AGE = 90

MONITOR_INTERVAL = 30

logger = logging.getLogger("opensky-monitor")


# ==========================================
# DEFAULT ARGUMENTS
# ==========================================

default_args = {
    "owner": "airflow",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=20),
}


# Both Spark paths use the same retry policy.
# retries=4 means up to 5 total attempts (1 initial + 4 retries).
SPARK_TASK_RETRIES = 4
SPARK_RETRY_DELAY = timedelta(minutes=2)
SPARK_MAX_RETRY_DELAY = timedelta(minutes=20)


# ==========================================
# PRODUCER ACTIVITY LOG READER
# ==========================================

MAX_PRODUCER_LOG_BYTES = 64 * 1024  # 64 KB per monitoring poke
MAX_PRODUCER_LOG_LINES = 20
MAX_PRODUCER_LINE_LENGTH = 500


def read_producer_logs(last_position=0):

    print("\n========== PRODUCER ACTIVITY LOGS ==========")

    if not os.path.exists(PRODUCER_LOG_FILE):

        print("PRODUCER LOG: FILE NOT FOUND")
        print("Expected path:", PRODUCER_LOG_FILE)

        return 0, last_position

    try:

        current_size = os.path.getsize(PRODUCER_LOG_FILE)

        # Handle log rotation or truncation.
        if current_size < last_position:

            print("WARNING: PRODUCER LOG FILE RESET OR ROTATED")

            last_position = 0

        # Limit the amount of data read per monitoring poke.
        start_position = last_position

        if current_size - start_position > MAX_PRODUCER_LOG_BYTES:

            start_position = current_size - MAX_PRODUCER_LOG_BYTES

            print(
                "WARNING: PRODUCER LOG BACKLOG DETECTED. "
                "Reading only the latest 64 KB."
            )

        with open(PRODUCER_LOG_FILE, "rb") as f:

            f.seek(start_position)

            # Avoid starting in the middle of a log line.
            if start_position > 0:

                f.readline()

            new_content = f.read(MAX_PRODUCER_LOG_BYTES)

            new_position = f.tell()

        if not new_content:

            print("NO NEW PRODUCER LOG ENTRIES")

            return 0, new_position

        lines = new_content.decode(
            "utf-8",
            errors="replace"
        ).splitlines()

        total_lines = len(lines)

        print("NEW PRODUCER LOG ENTRIES READ:", total_lines)

        # Display only the latest limited number of lines.
        selected_lines = lines[-MAX_PRODUCER_LOG_LINES:]

        if total_lines > MAX_PRODUCER_LOG_LINES:

            print(
                f"DISPLAY LIMIT: Showing latest "
                f"{MAX_PRODUCER_LOG_LINES} of {total_lines} lines."
            )

        for line in selected_lines:

            # Prevent unusually long individual lines.
            if len(line) > MAX_PRODUCER_LINE_LENGTH:

                line = (
                    line[:MAX_PRODUCER_LINE_LENGTH]
                    + "... [TRUNCATED]"
                )

            print(f"[KAFKA PRODUCER] {line}")

        return total_lines, new_position

    except Exception as exc:

        print("ERROR READING PRODUCER LOG:", exc)

        return 0, last_position


def register_hive_external_table():

    trino_url = "http://trino:8080/v1/statement"

    statements = [
        
        """
        CREATE TABLE IF NOT EXISTS hive.raw_landing.opensky_raw (
            icao24 VARCHAR,
            callsign VARCHAR,
            origin_country VARCHAR,
            time_position VARCHAR,
            last_contact VARCHAR,
            longitude VARCHAR,
            latitude VARCHAR,
            baro_altitude VARCHAR,
            on_ground VARCHAR,
            velocity VARCHAR,
            true_track VARCHAR,
            vertical_rate VARCHAR,
            geo_altitude VARCHAR,
            squawk VARCHAR,
            spi VARCHAR,
            position_source VARCHAR,
            delivery_id VARCHAR,
            requested_snapshot_time VARCHAR,

            partition VARCHAR
        )
        WITH (
            format = 'PARQUET',
            external_location =
                's3a://raw-data/Streaming/landing_parquet/sales_topic_avro/',
            partitioned_by = ARRAY['partition']
        )
        """,

        """
        CALL hive.system.sync_partition_metadata(
            'raw_landing',
            'opensky_raw',
            'ADD'
        )
        """,

        """
        SELECT COUNT(*)
        FROM hive.raw_landing.opensky_raw
        """

    ]

    headers = {
        "X-Trino-User": "airflow"
    }

    session = requests.Session()

    try:

        for sql in statements:

            response = session.post(
                trino_url,
                data=sql,
                headers=headers,
                timeout=60
            )

            response.raise_for_status()
            result = response.json()

            while True:

                if result.get("error"):
                    raise AirflowException(
                        f"Trino SQL failed: {result['error']}"
                    )

                next_uri = result.get("nextUri")

                if not next_uri:
                    break

                response = session.get(
                    next_uri,
                    headers=headers,
                    timeout=60
                )

                response.raise_for_status()
                result = response.json()

            print("Trino statement completed successfully.")

            if sql.strip().upper().startswith("SELECT COUNT(*)"):

                rows = result.get("data", [])

                if rows:
                    print("HIVE RAW ROW COUNT:", rows[0][0])

    finally:
        session.close()

    print(
        "Hive external table registration completed: "
        "hive.raw_landing.opensky_raw"
    )

# ==========================================
# JSON READER
# ==========================================

def check_producer_heartbeat():

    try:

        with open(
            PRODUCER_HEARTBEAT_FILE,
            "r",
            encoding="utf-8"
        ) as f:

            data = json.load(f)

        heartbeat_timestamp = float(
            data["heartbeat_timestamp"]
        )

        heartbeat_age = (
            time.time() - heartbeat_timestamp
        )

        print("\n========== PRODUCER HEARTBEAT ==========")

        print("STATUS:", data.get("status"))
        print("ACTIVITY:", data.get("activity"))

        print(
            "HEARTBEAT AGE:",
            round(heartbeat_age),
            "seconds"
        )

        print(
            "LAST PROGRESS:",
            data.get("last_progress_at")
        )

        if heartbeat_age > MAX_HEARTBEAT_AGE:

            print("WARNING: PRODUCER HEARTBEAT OUTDATED")

        else:

            print("PRODUCER HEARTBEAT: ACTIVE")

    except FileNotFoundError:

        print(
            "WARNING: PRODUCER HEARTBEAT FILE NOT FOUND"
        )

    except Exception as exc:

        print(
            "ERROR READING PRODUCER HEARTBEAT:",
            exc
        )

def read_json_file(path):

    if not os.path.exists(path):
        return None

    try:
        with open(path, "r", encoding="utf-8") as file:
            return json.load(file)

    except (json.JSONDecodeError, OSError) as exc:
        logger.warning("Cannot read %s: %s", path, exc)
        return None


# ==========================================
# CHECK OPENSKY API BEFORE SPARK
# ==========================================



def check_api_status():

    print("\n========== OPENSKY API PRE-CHECK ==========")

    # 1. Read API status
    api_status = read_json_file(API_STATUS_FILE)

    if api_status is None:
        print("API STATUS FILE UNAVAILABLE")
        return False

    status = api_status.get("status", "unknown")
    message = api_status.get("message", "No message")

    # 2. Validate API status timestamp
    updated_at = api_status.get("updated_at")

    if not updated_at:
        print("API STATUS TIMESTAMP MISSING")
        return False

    try:
        updated = datetime.fromisoformat(
            updated_at.replace("Z", "+00:00")
        )

        if updated.tzinfo is None:
            updated = updated.replace(tzinfo=timezone.utc)

        api_age = (
            datetime.now(timezone.utc) - updated
        ).total_seconds()

    except (ValueError, TypeError):
        raise AirflowException(
            "Invalid API status timestamp."
        )

    print("API STATUS:", status)
    print("MESSAGE:", message)
    print("API STATUS AGE:", round(api_age), "seconds")

    if api_age < -30:
        raise AirflowException(
            "API status timestamp is in the future."
        )

    if api_age > MAX_API_STATUS_AGE:
        print("API STATUS IS STALE. Waiting.")
        return False

    # 3. Read producer heartbeat
    heartbeat = read_json_file(PRODUCER_HEARTBEAT_FILE)

    if heartbeat is None:
        print("PRODUCER HEARTBEAT FILE UNAVAILABLE")
        return False

    try:
        heartbeat_timestamp = float(
            heartbeat["heartbeat_timestamp"]
        )

        heartbeat_age = time.time() - heartbeat_timestamp

    except (KeyError, ValueError, TypeError):
        raise AirflowException(
            "Invalid producer heartbeat timestamp."
        )

    print("PRODUCER STATUS:", heartbeat.get("status"))
    print("HEARTBEAT AGE:", round(heartbeat_age), "seconds")

    # 4. Validate heartbeat
    if heartbeat_age < -30:
        raise AirflowException(
            "Producer heartbeat timestamp is in the future."
        )

    if heartbeat_age > MAX_HEARTBEAT_AGE:
        print("Producer heartbeat is stale. Waiting.")
        return False

    if heartbeat.get("status") != "running":
        print("Producer is not running. Waiting.")
        return False

 
    # 5. Check live worker status
    workers = api_status.get("workers")

    if isinstance(workers, dict):

        live_worker = workers.get("live", {})
        live_status = live_worker.get("status", "unknown")

        print("\n========== WORKER STATUS ==========")
        print("LIVE WORKER:", live_status)
        print("LIVE MESSAGE:", live_worker.get("message"))

        if live_status in ("running", "ok"):
            print("\nLIVE STREAMING IS HEALTHY.")
            return True

        print("LIVE WORKER IS NOT READY. Waiting.")
        return False

    # Backward compatibility for older status files
    if status == "ok":
        return True

    print("OpenSky is not ready:", status)
    return False

# ==========================================
# READ SNAPSHOT STATISTICS
# ==========================================


def get_snapshot_statistics():

    state = read_json_file(STATE_FILE)

    if state is None:
        return None

    checkpoints = state.get("checkpoints", {})

    stats = {
        "TOTAL": len(checkpoints),
        "SUCCESS": 0,
        "PENDING": 0,
        "RETRYING": 0,
        "EXPIRED": 0,
        "UNKNOWN": 0,
    }

    latest_error = None
    latest_error_time = 0

    # ==========================================
    # SNAPSHOT STATISTICS
    # ==========================================

    for timestamp, item in checkpoints.items():

        status = item.get(
            "status", "UNKNOWN"
        ).upper()

        if status in stats:
            stats[status] += 1
        else:
            stats["UNKNOWN"] += 1

        attempt_status = item.get(
            "attempt_status", ""
        ).upper()

        if (
            status == "PENDING"
            and attempt_status in (
                "RETRYING",
                "WAITING_RETRY"
            )
        ):
            stats["RETRYING"] += 1

        error = item.get("last_error")
        error_time = item.get("last_attempt", 0)

        if error and error_time >= latest_error_time:

            latest_error = {
                "timestamp": timestamp,
                "message": error,
            }

            latest_error_time = error_time

    
    # ==========================================
    # DELIVERY STATISTICS
    # ==========================================

    sent_ids = set(state.get("sent_ids", []))
    dlq_ids = set(state.get("dlq_ids", []))

    dlq_attempts = state.get("dlq_attempts", {})

    attempted_ids = set(dlq_attempts.keys())

    # Unique DLQ IDs attempted but not confirmed.
    dlq_failed = attempted_ids - dlq_ids

    # ==========================================
    # SUCCESSFUL CHECKPOINT TOTALS
    # ==========================================

    successful_checkpoints = [
        item
        for item in checkpoints.values()
        if item.get("status") == "SUCCESS"
    ]

    main_success = sum(
        int(item.get("sent_records", 0))
        for item in successful_checkpoints
    )

    dlq_success = sum(
        int(item.get("dlq_records", 0))
        for item in successful_checkpoints
    )

    # ==========================================
    # PENDING RETRY
    # ==========================================

    pending_retry = sum(
        1
        for item in checkpoints.values()
        if (
            item.get("status") == "PENDING"
            and item.get("attempt_status", "").upper()
            in ("RETRYING", "WAITING_RETRY")
        )
    )

    # ==========================================
    # KAFKA DELIVERY METRICS
    # ==========================================

    total_dlq_attempts = sum(
        int(value)
        for value in dlq_attempts.values()
    )

    delivery_stats = {
        "MAIN_TOPIC_SUCCESS": main_success,
        "DLQ_SUCCESS": dlq_success,
        "DLQ_DELIVERY_FAILED": len(dlq_failed),
        "PENDING_RETRY": pending_retry,

        "MAIN_TOPIC_ACKNOWLEDGED": len(sent_ids),
        "DLQ_ACKNOWLEDGED": len(dlq_ids),
        "DLQ_TOTAL_ATTEMPTS": total_dlq_attempts,
        "DLQ_NOT_CONFIRMED": len(dlq_failed),
    }

    return stats, latest_error, delivery_stats

def get_spark_task_states(dag_run):

    task_id = "submit_spark_streaming"

    with create_session() as session:

        session.expire_all()

        state = session.query(
            TaskInstance.state
        ).filter(
            TaskInstance.dag_id == dag_run.dag_id,
            TaskInstance.run_id == dag_run.run_id,
            TaskInstance.task_id == task_id,
        ).scalar()

    return {
        "submit_spark_streaming": state
    }


# ==========================================
# CONTINUOUS OPENSKY MONITOR
# ==========================================

def monitor_opensky(**context):

    ti = context["ti"]
    dag_run = context["dag_run"]

    terminal_states = {
        "success",
        "failed",
        "skipped",
        "upstream_failed",
    }

    # Restore monitoring values from previous sensor pokes.
    previous_total = ti.xcom_pull(
        task_ids=ti.task_id,
        key="previous_total"
    )

    previous_status_time = ti.xcom_pull(
        task_ids=ti.task_id,
        key="previous_status_time"
    )

    no_new_checkpoint_count = ti.xcom_pull(
        task_ids=ti.task_id,
        key="no_new_checkpoint_count"
    ) or 0

    last_log_position = ti.xcom_pull(
        task_ids=ti.task_id,
        key="producer_log_position"
    ) or 0

    print("\n" + "=" * 55)
    print("OPEN SKY MONITORING CHECK")
    print("=" * 55)

    # ==========================================
    # 1. API STATUS
    # ==========================================

    api_status = read_json_file(API_STATUS_FILE)

    print("\n========== OPENSKY API STATUS ==========")

    if api_status is None:

        print("API STATUS: FILE MISSING OR UNREADABLE")

    else:

        status = api_status.get("status", "unknown")
        message = api_status.get("message", "No message")
        updated_at = api_status.get("updated_at")

        print(f"STATUS: {status.upper()}")
        print(f"MESSAGE: {message}")

        if updated_at:

            try:

                updated = datetime.fromisoformat(
                    updated_at.replace("Z", "+00:00")
                )

                if updated.tzinfo is None:

                    updated = updated.replace(
                        tzinfo=timezone.utc
                    )

                age = (
                    datetime.now(timezone.utc) - updated
                ).total_seconds()

                print(f"STATUS AGE: {int(age)} seconds")

                if age > MAX_API_STATUS_AGE:

                    print("WARNING: API STATUS IS OUTDATED")

                if updated_at == previous_status_time:

                    print("WARNING: NO NEW STATUS UPDATE")

                previous_status_time = updated_at

            except (ValueError, TypeError):

                print("WARNING: INVALID API TIMESTAMP")

    ti.xcom_push(
        key="previous_status_time",
        value=previous_status_time
    )

    # ==========================================
    # 2. PRODUCER HEARTBEAT
    # ==========================================

    check_producer_heartbeat()

    # ==========================================
    # 3. PRODUCER LOGS
    # ==========================================

    log_count, last_log_position = read_producer_logs(
        last_log_position
    )

    ti.xcom_push(
        key="producer_log_position",
        value=last_log_position
    )

    
    # ==========================================
    # 4. SNAPSHOT STATISTICS
    # ==========================================

    print("\n========== SNAPSHOT STATISTICS ==========")

    result = get_snapshot_statistics()

    if result is None:

        print("Snapshot checkpoint unavailable.")

    else:

        stats, latest_error, delivery_stats = result

        for name, count in stats.items():

            print(f"{name}: {count}")

        current_total = stats["TOTAL"]

        if previous_total is not None:

            difference = current_total - previous_total

            if difference == 0:

                no_new_checkpoint_count += 1

                print("NEW CHECKPOINTS: 0")

                if no_new_checkpoint_count == 1:

                    print("INFO: Waiting for new snapshots.")

                elif no_new_checkpoint_count % 10 == 0:

                    print(
                        "INFO: Still waiting for new snapshots. "
                        f"No changes for "
                        f"{no_new_checkpoint_count * MONITOR_INTERVAL} seconds."
                    )

            elif difference > 0:

                no_new_checkpoint_count = 0

                print(
                    f"NEW CHECKPOINTS DETECTED: +{difference}"
                )

            else:

                no_new_checkpoint_count = 0

                print(
                    f"WARNING: CHECKPOINT COUNT DECREASED: "
                    f"{difference}"
                )

        previous_total = current_total

        if latest_error:

            print("\nLATEST SNAPSHOT ERROR:")
            print(latest_error["message"])

        else:

            print("\nLATEST SNAPSHOT ERROR: NONE")

        # ==========================================
        # 4.1 DELIVERY DASHBOARD
        # ==========================================

        print("\n" + "=" * 55)
        print("KAFKA DELIVERY MONITORING")
        print("=" * 55)

        print(
            "\nMAIN TOPIC SUCCESS:",
            f"{delivery_stats['MAIN_TOPIC_SUCCESS']:,}"
        )

        print(
            "\nDLQ SUCCESS:",
            f"{delivery_stats['DLQ_SUCCESS']:,}"
        )

        print(
            "\nDLQ DELIVERY FAILED:",
            f"{delivery_stats['DLQ_DELIVERY_FAILED']:,}"
        )

        print(
            "\nPENDING RETRY:",
            f"{delivery_stats['PENDING_RETRY']:,}"
        )

        print("=" * 55)

        if delivery_stats["DLQ_DELIVERY_FAILED"] > 0:

            print(
                "WARNING: DLQ deliveries are not yet confirmed."
            )

        if delivery_stats["PENDING_RETRY"] > 0:

            print(
                "INFO: Snapshots are waiting for retry "
                "or currently being retried."
            )

        print("\n========== KAFKA DELIVERY STATISTICS ==========")

        print(
            "MAIN TOPIC ACKNOWLEDGED (TRACKED):",
            f"{delivery_stats['MAIN_TOPIC_ACKNOWLEDGED']:,}"
        )

        print(
            "DLQ ACKNOWLEDGED:",
            f"{delivery_stats['DLQ_ACKNOWLEDGED']:,}"
        )

        print(
            "DLQ TOTAL ATTEMPTS:",
            f"{delivery_stats['DLQ_TOTAL_ATTEMPTS']:,}"
        )

        print(
            "DLQ NOT CONFIRMED:",
            f"{delivery_stats['DLQ_NOT_CONFIRMED']:,}"
        )

    ti.xcom_push(
        key="previous_total",
        value=previous_total
    )

    ti.xcom_push(
        key="no_new_checkpoint_count",
        value=no_new_checkpoint_count
    )

    
    # ==========================================
    # 5. LIVE SPARK TASK STATUS
    # ==========================================

    spark_states = get_spark_task_states(dag_run)

    streaming_state = spark_states.get(
        "submit_spark_streaming"
    )

    print("\n========== SPARK PROCESSING STATUS ==========")

    print("LIVE STREAMING:", streaming_state)

    # ==========================================
    # 6. STOP OR RESCHEDULE MONITORING
    # ==========================================

    normalized_state = (
        str(streaming_state).lower()
        if streaming_state is not None
        else None
    )

    if normalized_state in terminal_states:

        print("LIVE SPARK STREAMING HAS FINISHED.")
        print("STOPPING OPENSKY MONITORING.")

        return True

    if normalized_state == "running":

        print("LIVE SPARK STREAMING IS RUNNING.")

    elif normalized_state == "up_for_retry":

        print("LIVE STREAMING IS WAITING FOR RETRY.")

    elif normalized_state == "queued":

        print("LIVE STREAMING IS QUEUED.")

    else:

        print("WAITING FOR LIVE SPARK STREAMING TO START.")

    print(
        f"Next monitoring check in {MONITOR_INTERVAL} seconds."
    )

    return False

# ==========================================
# DAG CONFIGURATION
# ==========================================

with DAG(

    dag_id="streaming_sales_etl",

    default_args=default_args,

    start_date=datetime(2024, 1, 1),

    schedule=None,

    catchup=False,

    max_active_runs=1,
    max_active_tasks=2,

    tags=[
        "sales",
        "streaming",
        "spark",
        "opensky",
        "monitoring",
    ],

) as dag:

    # ======================================
    # WAIT FOR KAFKA
    # ======================================

    wait_kafka = TimeDeltaSensor(

        task_id="wait_kafka_ready",

        delta=timedelta(seconds=15),

        mode="reschedule",

    )

    # ======================================
    # CHECK OPENSKY API
    # ======================================

    api_check = PythonSensor(

        task_id="check_opensky_api",

        python_callable=check_api_status,

        poke_interval=30,

        timeout=21600,

        mode="reschedule",

        retries=0,

    )

    register_hive_table = PythonOperator(
        task_id="register_hive_external_table",
        python_callable=register_hive_external_table
    )

    # ======================================
    # SPARK STREAMING ETL
    # ======================================

    spark_stream = SparkSubmitOperator(
        task_id="submit_spark_streaming",
        application="/opt/airflow/Etl/Etl_stream.py",
        conn_id="spark_default",
        name="arrow-spark",
        verbose=True,

        packages=",".join([
            "org.apache.spark:spark-avro_2.12:3.5.0",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
            "org.apache.hadoop:hadoop-aws:3.3.4",
            "org.apache.hadoop:hadoop-client-runtime:3.3.4",
            "com.amazonaws:aws-java-sdk-bundle:1.12.262",
        ]),

        conf={
            "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
            "spark.hadoop.fs.s3a.access.key": "YOUR_ACCESS_KEY",
            "spark.hadoop.fs.s3a.secret.key": "YOUR_SECRET_KEY",
            "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
            "spark.hadoop.fs.s3a.impl":
                "org.apache.hadoop.fs.s3a.S3AFileSystem",

            "spark.executor.memory": "1g",
            "spark.executor.cores": "2",
            "spark.cores.max": "2",
            "spark.driver.memory": "1536m",

            "spark.sql.shuffle.partitions": "4",
            "spark.default.parallelism": "2",
            "spark.dynamicAllocation.enabled": "false",
        },

        retries=SPARK_TASK_RETRIES,
        retry_delay=SPARK_RETRY_DELAY,
        retry_exponential_backoff=True,
        max_retry_delay=SPARK_MAX_RETRY_DELAY,
    )

    # ======================================
    # CONTINUOUS MONITORING
    # ======================================

    monitor = PythonSensor(
        task_id="monitor_opensky",
        python_callable=monitor_opensky,
        poke_interval=MONITOR_INTERVAL,
        timeout=604800,
        mode="reschedule",
    )

    # ======================================
    # FINAL TASK DEPENDENCIES
    # ======================================

    wait_kafka >> register_hive_table
    register_hive_table >> api_check
    api_check >> spark_stream

    wait_kafka >> monitor
