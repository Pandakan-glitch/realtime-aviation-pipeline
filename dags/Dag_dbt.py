from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor
from airflow.models import Variable
from datetime import datetime, timedelta

import json
import logging
import urllib.error
import urllib.request


# =========================================================
# CONFIGURATION
# =========================================================

TRINO_URL = "http://trino:8080/v1/statement"
TRINO_USER = "airflow"
TRINO_HTTP_TIMEOUT = 60

SILVER_TABLE = "iceberg.silver.streaming_clean"

# Updated only after the complete Gold dbt pipeline succeeds.
GOLD_WATERMARK_VARIABLE = "opensky_gold_last_silver_ingested_at"

# On the first run, use the Unix epoch so existing Silver data
# is processed once instead of waiting for a new microbatch.
INITIAL_WATERMARK = "1970-01-01T00:00:00Z"


def trino_query(sql):
    """Execute a Trino SQL statement through its HTTP API and return all rows."""
    request = urllib.request.Request(
        TRINO_URL,
        data=sql.encode("utf-8"),
        headers={
            "X-Trino-User": TRINO_USER,
            "X-Trino-Catalog": "iceberg",
            "X-Trino-Schema": "silver",
            "Content-Type": "text/plain; charset=utf-8",
        },
        method="POST",
    )

    rows = []

    try:
        with urllib.request.urlopen(request, timeout=TRINO_HTTP_TIMEOUT) as response:
            result = json.loads(response.read().decode("utf-8"))

        while True:
            if result.get("error"):
                raise RuntimeError(
                    f"Trino query failed: {result['error'].get('message', result['error'])}"
                )

            rows.extend(result.get("data", []))
            next_uri = result.get("nextUri")

            if not next_uri:
                break

            next_request = urllib.request.Request(
                next_uri,
                headers={"X-Trino-User": TRINO_USER},
                method="GET",
            )
            with urllib.request.urlopen(
                next_request, timeout=TRINO_HTTP_TIMEOUT
            ) as response:
                result = json.loads(response.read().decode("utf-8"))

        return rows

    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Trino HTTP error {exc.code}: {body}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Unable to connect to Trino: {exc}") from exc


def get_last_successful_watermark():
    return Variable.get(
        GOLD_WATERMARK_VARIABLE,
        default_var=INITIAL_WATERMARK,
    )


def has_new_silver_data(**context):
    """Sensor succeeds only when Silver has ingested_at newer than the watermark."""
    watermark = get_last_successful_watermark()

    sql = f"""
        SELECT 1
        FROM {SILVER_TABLE}
        WHERE ingested_at > from_iso8601_timestamp('{watermark}')
        LIMIT 1
    """

    rows = trino_query(sql)

    if rows:
        logging.info(
            "New Silver data detected. Previous successful Gold watermark: %s",
            watermark,
        )
        return True

    logging.info(
        "No new Silver data yet. Waiting. Current Gold watermark: %s",
        watermark,
    )
    return False


def capture_silver_watermark(**context):
    """Capture a fixed cutoff before dbt starts; commit it only after dbt succeeds."""
    sql = f"""
        SELECT to_iso8601(MAX(ingested_at))
        FROM {SILVER_TABLE}
    """

    rows = trino_query(sql)
    if not rows or not rows[0] or not rows[0][0]:
        raise RuntimeError("No Silver ingested_at value was returned after the sensor passed.")

    captured_watermark = rows[0][0]
    logging.info("Captured Silver watermark for this Gold run: %s", captured_watermark)
    context["ti"].xcom_push(key="captured_silver_watermark", value=captured_watermark)


def commit_gold_watermark(**context):
    """Advance the watermark only after dim and fact dbt tasks all succeed."""
    captured_watermark = context["ti"].xcom_pull(
        task_ids="capture_silver_watermark",
        key="captured_silver_watermark",
    )

    if not captured_watermark:
        raise RuntimeError("Captured Silver watermark is missing; refusing to advance it.")

    Variable.set(GOLD_WATERMARK_VARIABLE, captured_watermark)
    logging.info(
        "Gold dbt pipeline succeeded. Updated %s to %s",
        GOLD_WATERMARK_VARIABLE,
        captured_watermark,
    )


# =========================================================
# DAG
# =========================================================

default_args = {
    "owner": "airflow",
    "retries": 0,
}

with DAG(
    dag_id="opensky_gold_dbt_pipeline",
    start_date=datetime(2026, 8, 1),
    schedule=timedelta(minutes=5),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    default_args=default_args,
    tags=["opensky", "dbt", "gold", "realtime"],
) as dag:

    wait_for_new_silver_data = PythonSensor(
        task_id="wait_for_new_silver_data",
        python_callable=has_new_silver_data,
        mode="reschedule",
        poke_interval=300,
        timeout=365 * 24 * 60 * 60,
        retries=0,
        pool="opensky_batch",
        pool_slots=1,
    )

    capture_silver_watermark_task = PythonOperator(
        task_id="capture_silver_watermark",
        python_callable=capture_silver_watermark,
        pool="opensky_batch",
        pool_slots=1,
    )

    dim_aircraft = BashOperator(
        task_id="dim_aircraft",
        bash_command="""
        cd /opt/airflow/dbt-projects/opensky_dbt &&
        /home/airflow/.local/bin/dbt run --select dim_aircraft
        """,
        pool="opensky_batch",
        pool_slots=1,
    )

    dim_flight_date = BashOperator(
        task_id="dim_flight_date",
        bash_command="""
        cd /opt/airflow/dbt-projects/opensky_dbt &&
        /home/airflow/.local/bin/dbt run --select dim_flight_date
        """,
        pool="opensky_batch",
        pool_slots=1,
    )

    fact_flights = BashOperator(
        task_id="fact_flights",
        bash_command="""
        cd /opt/airflow/dbt-projects/opensky_dbt &&
        /home/airflow/.local/bin/dbt run --select fact_flights
        """,
        pool="opensky_batch",
        pool_slots=1,
    )

    update_gold_watermark = PythonOperator(
        task_id="update_gold_watermark",
        python_callable=commit_gold_watermark,
        pool="opensky_batch",
        pool_slots=1,
    )

    (
        wait_for_new_silver_data
        >> capture_silver_watermark_task
        >> dim_aircraft
        >> dim_flight_date
        >> fact_flights
        >> update_gold_watermark
    )
