
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor

import json
import urllib.error
import urllib.request

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType,
    BooleanType,
    IntegerType
)
from pyspark.sql.window import Window


# ============================================================
# AIRFLOW DEFAULTS
# ============================================================
default_args = {
    "owner": "airflow",
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
}


CLEAN_TABLE = "iceberg.silver.streaming_clean"
DIRTY_TABLE = "iceberg.dirty.dirty_master"


# ============================================================
# EXPECTED DATA TYPES
# ============================================================
expected_types = StructType([
    StructField("icao24", StringType(), True),
    StructField("callsign", StringType(), True),
    StructField("origin_country", StringType(), True),
    StructField("time_position", LongType(), True),
    StructField("last_contact", LongType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("baro_altitude", DoubleType(), True),
    StructField("on_ground", BooleanType(), True),
    StructField("velocity", DoubleType(), True),
    StructField("true_track", DoubleType(), True),
    StructField("vertical_rate", DoubleType(), True),
    StructField("geo_altitude", DoubleType(), True),
    StructField("squawk", IntegerType(), True),
    StructField("spi", BooleanType(), True),
    StructField("position_source", IntegerType(), True)
])


# ============================================================
# CREATE SPARK SESSION
# ============================================================
def create_spark_session():

    builder = (
        SparkSession.builder
        .appName("clean_dirty_opensky_data")
        .master("local[1]")

        .config("spark.driver.memory", "1g")
        .config("spark.driver.maxResultSize", "256m")

        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "1")

        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")

        .config("spark.memory.fraction", "0.5")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.host", "localhost")

        # Iceberg + Nessie
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
            "org.projectnessie.spark.extensions.NessieSparkSessionExtensions"
        )
        .config(
            "spark.sql.catalog.iceberg",
            "org.apache.iceberg.spark.SparkCatalog"
        )
        .config(
            "spark.sql.catalog.iceberg.catalog-impl",
            "org.apache.iceberg.nessie.NessieCatalog"
        )
        .config(
            "spark.sql.catalog.iceberg.uri",
            "http://nessie:19120/api/v2"
        )
        .config("spark.sql.catalog.iceberg.ref", "main")
        .config(
            "spark.sql.catalog.iceberg.warehouse",
            "s3a://raw-data/warehouse"
        )
        .config(
            "spark.sql.catalog.iceberg.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO"
        )

        # MinIO
        .config(
            "spark.sql.catalog.iceberg.s3.endpoint",
            "http://minio:9000"
        )
        .config(
            "spark.sql.catalog.iceberg.s3.path-style-access",
            "true"
        )
        .config(
            "spark.sql.catalog.iceberg.s3.region",
            "us-east-1"
        )
        .config(
            "spark.sql.catalog.iceberg.s3.access-key-id",
            "minioadmin"
        )
        .config(
            "spark.sql.catalog.iceberg.s3.secret-access-key",
            "minioadmin"
        )

        # Hadoop S3A
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            "http://minio:9000"
        )
        .config(
            "spark.hadoop.fs.s3a.access.key",
            "minioadmin"
        )
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            "minioadmin"
        )
        .config(
            "spark.hadoop.fs.s3a.path.style.access",
            "true"
        )
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            "false"
        )
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem"
        )
    )

    return builder.getOrCreate()


# ============================================================
# 1. READ DIRTY AIRCRAFT DATA
# ============================================================
def read_dirty_data(spark):

    print("STEP 1: READING DIRTY AIRCRAFT DATA")

    dirty_df = spark.table(DIRTY_TABLE)

    print("Dirty data loaded.")

    return dirty_df


# ============================================================
# 2. FILTER AIRCRAFT ON THE GROUND
# ============================================================
def filter_ground_aircraft(spark, dirty_df):

    print("STEP 2: FILTERING AIRCRAFT ON THE GROUND")

    ground_df = dirty_df.filter(
        F.lower(
            F.trim(F.col("on_ground"))
        ) == "true"
    )

    print("Ground aircraft filtering completed.")

    return ground_df


# ============================================================
# 3A. VALIDATE NON-NEGATIVE NUMERIC COLUMNS
# ============================================================
def validate_non_negative_values(typed_df):

    print("VALIDATING NON-NEGATIVE NUMERIC COLUMNS")

    non_negative_columns = [
        "time_position",
        "last_contact",
        "velocity",
        "true_track",
        "squawk",
        "position_source"
    ]

    negative_condition = F.lit(False)

    for column_name in non_negative_columns:
        negative_condition = (
            negative_condition
            | (
                F.col(column_name).isNotNull()
                & (F.col(column_name) < 0)
            )
        )

    negative_df = typed_df.filter(negative_condition)

    non_negative_df = typed_df.filter(~negative_condition)

    print("Negative value filtering completed.")

    print("NEGATIVE VALUE COUNTS BY COLUMN:")

    negative_counts = [
        F.sum(
            F.when(
                F.col(column_name).isNotNull()
                & (F.col(column_name) < 0),
                1
            ).otherwise(0)
        ).alias(column_name)
        for column_name in non_negative_columns
    ]

    typed_df.agg(*negative_counts).show(truncate=False)

    return non_negative_df


# ============================================================
# 3A. FILTER NUMERIC-ONLY ICAO24
# ============================================================
def filter_numeric_icao24(typed_df):

    print("FILTERING NUMERIC-ONLY ICAO24 RECORDS")

    numeric_df = typed_df.filter(
        F.col("icao24").isNotNull()
        & F.trim(F.col("icao24")).rlike("^[0-9]{6}$")
    )

    print("Numeric ICAO24 filtering completed.")

    return numeric_df


# ============================================================
# 3B. VALIDATE NUMERIC ICAO24 RECORDS
# ============================================================
def validate_numeric_icao24(numeric_df):

    print("VALIDATING NUMERIC ICAO24 RECORDS")

    valid_condition = (
        F.col("icao24").isNotNull()
        & F.trim(F.col("icao24")).rlike("^[0-9]{6}$")
        & F.col("origin_country").isNotNull()
        & (F.trim(F.col("origin_country")) != "")
        & F.col("last_contact").isNotNull()
        & F.col("on_ground").isNotNull()
    )

    valid_numeric_df = numeric_df.filter(valid_condition)

    print("Numeric ICAO24 validation completed.")

    return valid_numeric_df


# ============================================================
# 4. VALIDATE REQUIRED COLUMNS
# ============================================================
def validate_required_columns(spark, typed_df):

    print("STEP 4: VALIDATING REQUIRED COLUMNS")

    required_columns = [
        "icao24",
        "origin_country",
        "on_ground",
        "last_contact"
    ]

    valid_condition = F.lit(True)

    for column_name in required_columns:

        condition = F.col(column_name).isNotNull()

        if column_name in ["icao24", "origin_country"]:
            condition = (
                condition
                & (F.trim(F.col(column_name)) != "")
            )

        valid_condition = valid_condition & condition

    valid_df = typed_df.filter(valid_condition)

    invalid_df = typed_df.filter(~valid_condition)

    print("Required column validation completed.")

    print("NULL COUNTS BY REQUIRED COLUMN:")

    null_counts = [
        F.sum(
            F.when(
                F.col(column_name).isNull()
                | (
                    F.trim(F.col(column_name)) == ""
                    if column_name in ["icao24", "origin_country"]
                    else F.lit(False)
                ),
                1
            ).otherwise(0)
        ).alias(column_name)
        for column_name in required_columns
    ]

    typed_df.agg(*null_counts).show(truncate=False)

    return valid_df


# ============================================================
# 5. REMOVE DUPLICATE RECORDS
# ============================================================
def deduplicate_data(spark, valid_df):

    print("STEP 5: REMOVING DUPLICATE RECORDS")

    if "row_hash" not in valid_df.columns:
        raise ValueError(
            "row_hash is required for duplicate prevention."
        )

    valid_df = valid_df.filter(
        F.col("row_hash").isNotNull()
        & (F.trim(F.col("row_hash")) != "")
    )

    window_spec = Window.partitionBy("row_hash").orderBy(
        F.col("last_contact").desc_nulls_last()
    )

    deduplicated_df = (
        valid_df
        .withColumn(
            "_rn",
            F.row_number().over(window_spec)
        )
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    print("Deduplication completed.")

    return deduplicated_df


# ============================================================
# 6. EXCLUDE EXISTING CLEAN RECORDS
# ============================================================
def exclude_existing_records(spark, deduplicated_df):

    print("STEP 6: CHECKING EXISTING CLEAN RECORDS")

    target_schema = spark.table(CLEAN_TABLE).schema

    target_columns = set(target_schema.fieldNames())

    if "row_hash" not in target_columns:
        raise ValueError(
            "The clean table must contain row_hash."
        )

    existing_hashes = (
        spark.table(CLEAN_TABLE)
        .select("row_hash")
        .filter(F.col("row_hash").isNotNull())
        .distinct()
    )

    new_records = deduplicated_df.join(
        existing_hashes,
        on="row_hash",
        how="left_anti"
    )

    print("Existing clean records excluded.")

    return new_records


# ============================================================
# 7. LOAD VALID AIRCRAFT DATA
# ============================================================
def load_clean_data(spark, new_records):

    print("STEP 7: LOADING VALID AIRCRAFT DATA")

    target_schema = spark.table(CLEAN_TABLE).schema

    source_columns = set(new_records.columns)

    select_expressions = []

    for field in target_schema.fields:

        if field.name == "ingested_at" and "logged_at" in source_columns:

            expression = F.col("logged_at").cast(field.dataType)

        elif field.name in source_columns:

            expression = F.col(field.name).cast(field.dataType)

        else:

            expression = F.lit(None).cast(field.dataType)

        select_expressions.append(
            expression.alias(field.name)
        )

    load_df = new_records.select(*select_expressions)

    load_df.write.insertInto(
        CLEAN_TABLE,
        overwrite=False
    )

    print("Valid records inserted into clean table.")

    return None


# ============================================================
# 8. DELETE SUCCESSFULLY LOADED DIRTY RECORDS
# ============================================================
def delete_cleaned_dirty_rows(spark, *dataframes):

    print("REMOVING SUCCESSFULLY LOADED DIRTY RECORDS")

    clean_hashes = (
        spark.table(CLEAN_TABLE)
        .select("row_hash")
        .filter(F.col("row_hash").isNotNull())
        .distinct()
    )

    combined_hashes = dataframes[0].select("row_hash")

    for df in dataframes[1:]:

        combined_hashes = combined_hashes.unionByName(
            df.select("row_hash")
        )

    valid_hashes = (
        combined_hashes
        .filter(F.col("row_hash").isNotNull())
        .distinct()
    )

    loaded_hashes = valid_hashes.join(
        clean_hashes,
        on="row_hash",
        how="inner"
    )

    loaded_hashes.createOrReplaceTempView(
        "successfully_loaded_hashes"
    )

    spark.sql(f"""
        DELETE FROM {DIRTY_TABLE} d
        WHERE EXISTS (
            SELECT 1
            FROM successfully_loaded_hashes v
            WHERE v.row_hash = d.row_hash
        )
    """)

    print("Successfully loaded dirty records removed.")

# ============================================================
# 2. CONVERT DIRTY DATA INTO EXPECTED DATA TYPES
# ============================================================
def clean_data_types(spark, dirty_df):

    print("STEP 2: CONVERTING DATA TYPES")

    # Convert columns according to the expected schema
    typed_df = dirty_df

    for field in expected_types.fields:

        column_name = field.name
        data_type = field.dataType

        if column_name not in typed_df.columns:
            raise ValueError(
                f"Missing required source column: {column_name}"
            )

        if isinstance(data_type, StringType):
            typed_expression = F.trim(F.col(column_name).cast("string"))
        else:
            # Treat empty strings as NULL before casting. This avoids
            # ANSI cast errors for blank optional numeric/boolean values.
            raw_value = F.trim(F.col(column_name).cast("string"))
            typed_expression = F.when(
                raw_value.isNull() | (raw_value == ""),
                F.lit(None).cast(data_type)
            ).otherwise(
                raw_value.cast(data_type)
            )

        typed_df = typed_df.withColumn(
            column_name,
            typed_expression
        )

    print("Data type conversion completed.")

    return typed_df

# ============================================================
# TRINO HTTP CLIENT - NO TRINO AIRFLOW PROVIDER REQUIRED
# ============================================================
TRINO_URL = "http://trino:8080/v1/statement"
TRINO_USER = "airflow"
TRINO_HTTP_TIMEOUT = 60


def trino_query_has_rows(sql):
    """Run a Trino query through its HTTP API and detect a returned row.

    This uses Python's standard library, so the Trino Airflow provider
    does not need to be installed in the Airflow image.
    """

    headers = {
        "X-Trino-User": TRINO_USER,
        "X-Trino-Catalog": "iceberg",
        "X-Trino-Schema": "dirty",
        "Content-Type": "text/plain; charset=utf-8",
        "Accept": "application/json",
    }

    def read_response(request):
        try:
            with urllib.request.urlopen(
                request,
                timeout=TRINO_HTTP_TIMEOUT
            ) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(
                f"Trino HTTP error {exc.code}: {body}"
            ) from exc
        except urllib.error.URLError as exc:
            raise RuntimeError(
                f"Could not connect to Trino at {TRINO_URL}: {exc}"
            ) from exc

    request = urllib.request.Request(
        TRINO_URL,
        data=sql.encode("utf-8"),
        headers=headers,
        method="POST",
    )

    result = read_response(request)

    while True:
        if result.get("error"):
            raise RuntimeError(
                "Trino query failed: "
                + json.dumps(result["error"], ensure_ascii=False)
            )

        # The eligibility query uses SELECT 1 ... LIMIT 1.
        # One returned row is enough to release the sensor.
        if result.get("data"):
            return True

        next_uri = result.get("nextUri")
        if not next_uri:
            return False

        request = urllib.request.Request(
            next_uri,
            headers=headers,
            method="GET",
        )
        result = read_response(request)


# ============================================================
# LIGHTWEIGHT CHECK: ARE THERE RECORDS ELIGIBLE FOR SILVER?
# ============================================================
def has_new_clean_records():
    """Check eligibility in Trino without starting a Spark session."""

    print("Checking dirty records through Trino HTTP API...")

    # Match the active validation rules in clean_dirty_data():
    # - required icao24, origin_country, on_ground and last_contact
    # - non-negative time_position, last_contact, velocity, true_track,
    #   squawk and position_source
    # - non-empty row_hash
    # - exclude row_hash values already present in Silver
    #
    # TRY_CAST also avoids waking Spark for rows that would fail the
    # expected type conversions in the Spark cleaning step.
    numeric_cast_checks = [
        ("time_position", "BIGINT"),
        ("last_contact", "BIGINT"),
        ("longitude", "DOUBLE"),
        ("latitude", "DOUBLE"),
        ("baro_altitude", "DOUBLE"),
        ("velocity", "DOUBLE"),
        ("true_track", "DOUBLE"),
        ("vertical_rate", "DOUBLE"),
        ("geo_altitude", "DOUBLE"),
        ("squawk", "INTEGER"),
        ("position_source", "INTEGER"),
    ]

    castable_conditions = []
    for column_name, trino_type in numeric_cast_checks:
        castable_conditions.append(
            f"(d.{column_name} IS NULL "
            f"OR TRIM(d.{column_name}) = '' "
            f"OR TRY_CAST(NULLIF(TRIM(d.{column_name}), '') AS {trino_type}) IS NOT NULL)"
        )

    # spi is optional, but it is also cast to BOOLEAN by Spark.
    castable_conditions.append(
        "(d.spi IS NULL OR TRIM(d.spi) = '' "
        "OR TRY_CAST(NULLIF(TRIM(d.spi), '') AS BOOLEAN) IS NOT NULL)"
    )

    non_negative_columns = [
        ("time_position", "BIGINT"),
        ("last_contact", "BIGINT"),
        ("velocity", "DOUBLE"),
        ("true_track", "DOUBLE"),
        ("squawk", "INTEGER"),
        ("position_source", "INTEGER"),
    ]

    non_negative_conditions = []
    for column_name, trino_type in non_negative_columns:
        non_negative_conditions.append(
            "COALESCE("
            f"TRY_CAST(NULLIF(TRIM(d.{column_name}), '') AS {trino_type}) < 0, "
            "FALSE)"
        )

    conditions = [
        "d.icao24 IS NOT NULL",
        "TRIM(d.icao24) <> ''",
        "d.origin_country IS NOT NULL",
        "TRIM(d.origin_country) <> ''",
        "TRY_CAST(NULLIF(TRIM(d.last_contact), '') AS BIGINT) IS NOT NULL",
        "TRY_CAST(NULLIF(TRIM(d.on_ground), '') AS BOOLEAN) IS NOT NULL",
        "d.row_hash IS NOT NULL",
        "TRIM(d.row_hash) <> ''",
        *castable_conditions,
        "NOT (" + " OR ".join(non_negative_conditions) + ")",
    ]

    sql = f"""
        SELECT 1
        FROM {DIRTY_TABLE} d
        WHERE {' AND '.join(conditions)}
          AND NOT EXISTS (
              SELECT 1
              FROM {CLEAN_TABLE} s
              WHERE s.row_hash = d.row_hash
          )
        LIMIT 1
    """

    print("Submitting lightweight eligibility query to Trino...")
    found = trino_query_has_rows(sql)

    if found:
        print(
            "ELIGIBLE NEW RECORD FOUND. "
            "The sensor will allow the Spark cleaning task to run."
        )
    else:
        print(
            "NO ELIGIBLE NEW RECORDS FOR SILVER. "
            "The sensor will wait and check again later."
        )

    return found


# ============================================================
# MAIN FUNCTION
# ============================================================
def clean_dirty_data():

    spark = create_spark_session()

    try:

        print("=" * 60)
        print("STARTING OPENSKY DIRTY DATA CLEANING")
        print("=" * 60)

        # ====================================================
        # STEP 1: READ DIRTY DATA
        # ====================================================

        dirty_df = read_dirty_data(spark)

        # ====================================================
        # STEP 2: CONVERT DATA TYPES
        # ====================================================

        typed_df = clean_data_types(
            spark,
            dirty_df
        )

        # ====================================================
        # STEP 3: VALIDATE NEGATIVE VALUES (SEPARATE RULE)
        # ====================================================

        print("=" * 60)
        print("VALIDATING NON-NEGATIVE AIRCRAFT COLUMNS")
        print("=" * 60)

        non_negative_df = validate_non_negative_values(
            typed_df
        )

        # Records containing any negative value are excluded from
        # the cleaning pipeline and remain in the dirty table.

        # ====================================================
        # STEP 4: VALIDATE FOUR REQUIRED COLUMNS
        # ====================================================

        print("=" * 60)
        print("VALIDATING REQUIRED AIRCRAFT COLUMNS")
        print("=" * 60)

        valid_df = validate_required_columns(
            spark,
            non_negative_df
        )

        # Invalid records are intentionally NOT deleted.
        # They remain in the dirty table.

        # ====================================================
        # STEP 5: REMOVE DUPLICATES
        # ====================================================

        deduplicated_df = deduplicate_data(
            spark,
            valid_df
        )

        # ====================================================
        # STEP 6: EXCLUDE EXISTING CLEAN RECORDS
        # ====================================================

        new_records = exclude_existing_records(
            spark,
            deduplicated_df
        )

        # ====================================================
        # STEP 7: LOAD VALID RECORDS INTO CLEAN TABLE
        # ====================================================

        # Recheck inside Spark because dirty/Silver data can change after
        # the Trino sensor succeeds but before this task starts.
        if new_records.limit(1).count() > 0:
            load_clean_data(
                spark,
                new_records
            )
        else:
            print(
                "No new records remain eligible for Silver. "
                "Skipping the empty insert."
            )

        # ====================================================
        # STEP 8: DELETE ONLY SUCCESSFULLY LOADED RECORDS
        # ====================================================

        print("=" * 60)
        print("REMOVING SUCCESSFULLY LOADED DIRTY RECORDS")
        print("=" * 60)

        delete_cleaned_dirty_rows(
            spark,
            deduplicated_df
        )

        # ====================================================
        # STEP 9: FINAL COUNTS
        # ====================================================

        print("=" * 60)
        print("FINAL CLEAN TABLE COUNT")
        print("=" * 60)

        spark.sql(f"""
            SELECT COUNT(*) AS clean_count
            FROM {CLEAN_TABLE}
        """).show()

        print("REMAINING DIRTY RECORDS")

        spark.sql(f"""
            SELECT COUNT(*) AS dirty_count
            FROM {DIRTY_TABLE}
        """).show()

        print("=" * 60)
        print("OPENSKY DIRTY DATA CLEANING COMPLETED")
        print("=" * 60)

    finally:

        spark.stop()



# ============================================================
# AIRFLOW DAG - WAIT FOR ELIGIBLE DATA, THEN RUN SPARK
# ============================================================

with DAG(
    dag_id="clean_dirty_opensky_data",

    default_args=default_args,

    description=(
        "Wait for eligible dirty OpenSky records using Trino, "
        "then load them into Silver using Spark"
    ),

    start_date=datetime(2026, 1, 1),

    # Start another run after the previous run finishes.
    schedule=timedelta(minutes=1),

    catchup=False,

    # Prevent overlapping Spark cleaning jobs and waiting runs.
    max_active_runs=1,
    max_active_tasks=2,

    tags=[
        "opensky",
        "dirty-data",
        "cleanup",
        "realtime",
        "trino-sensor"
    ],

) as dag:

    # This sensor uses Trino HTTP only. It does not create a Spark session.
    wait_for_eligible_dirty_data = PythonSensor(
        task_id="wait_for_eligible_dirty_data",
        python_callable=has_new_clean_records,
        poke_interval=300,              # Check every 5 minutes
        timeout=365 * 24 * 60 * 60,    # Wait up to one year
        mode="reschedule",             # Release worker between checks
        retries=0,
        pool="opensky_batch",
        pool_slots=1,
    )

    # Spark starts only after the Trino sensor finds an eligible record.
    clean_dirty_task = PythonOperator(
        task_id="clean_dirty_opensky_data",
        python_callable=clean_dirty_data,
        retries=0,
        pool="opensky_batch",
        pool_slots=1,
    )

    wait_for_eligible_dirty_data >> clean_dirty_task
