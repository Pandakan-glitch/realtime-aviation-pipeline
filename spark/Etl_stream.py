import os
os.environ["PYSPARK_PYTHON"] = "/usr/bin/python3"
os.environ["PYSPARK_DRIVER_PYTHON"] = "/usr/bin/python3"
import re
import time
import logging
import json
import hashlib
import argparse
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
from functools import reduce as functools_reduce
from minio import Minio
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import *
from pyspark import StorageLevel
from pyspark.sql.functions import to_date, col, trim, when, countDistinct, levenshtein, lower, expr, array, struct, lit, explode, current_timestamp, sha2, concat_ws, to_json, concat, coalesce
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType,
    FloatType, DoubleType,
    DateType, NumericType, ArrayType, MapType, LongType, BooleanType, TimestampType
)
from functools import reduce as functools_reduce
from pyspark.sql.window import Window
parser = argparse.ArgumentParser()

parser.add_argument(
    '--kafka-bootstrap-servers',
    default='kafka:9092'
)

parser.add_argument(
    '--postgres-url',
    default='jdbc:postgresql://postgres:5432/Test_Tb'
)

parser.add_argument(
    '--postgres-user',
    default='postgres'
)

parser.add_argument(
    '--postgres-password',
    default='Mics0123'
)

parser.add_argument(
    '--topic',
    default='sales_topic_avro'
)

args = parser.parse_args()

# Create SparkSession (works in cluster mode too)
spark = (
    SparkSession.builder
    .appName("SalesStreamingETL")
    .enableHiveSupport()

    .config(
        "hive.metastore.uris",
        "thrift://hive-metastore:9083"
    )

    # Spark resources
    .config("spark.executor.memory", "1g")
    .config("spark.cores.max", "2")

    # Iceberg + Nessie
    .config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
        "org.projectnessie.spark.extensions.NessieSparkSessionExtensions"
    )
    .config(
        "spark.sql.catalog.nessie",
        "org.apache.iceberg.spark.SparkCatalog"
    )
    .config(
        "spark.sql.catalog.nessie.catalog-impl",
        "org.apache.iceberg.nessie.NessieCatalog"
    )
    .config(
        "spark.sql.catalog.nessie.uri",
        "http://nessie:19120/api/v2"
    )
    .config("spark.sql.catalog.nessie.ref", "main")
    .config(
        "spark.sql.catalog.nessie.warehouse",
        "s3a://raw-data/warehouse"
    )
    .config(
        "spark.sql.catalog.nessie.authentication.type",
        "NONE"
    )

    # MinIO / S3A
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config(
        "spark.hadoop.fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem"
    )
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")

    .getOrCreate()
)
spark.conf.set("spark.sql.parquet.binaryAsString", "true")

spark.sparkContext.setLogLevel("WARN")

# =====================================================
# 3️⃣ DEFINE SCHEMAS
# =====================================================

raw_schema = StructType([
    StructField("icao24", StringType(), True),
    StructField("callsign", StringType(), True),
    StructField("origin_country", StringType(), True),
    StructField("time_position", StringType(), True),
    StructField("last_contact", StringType(), True),
    StructField("longitude", StringType(), True),
    StructField("latitude", StringType(), True),
    StructField("baro_altitude", StringType(), True),
    StructField("on_ground", StringType(), True),
    StructField("velocity", StringType(), True),
    StructField("true_track", StringType(), True),
    StructField("vertical_rate", StringType(), True),
    StructField("geo_altitude", StringType(), True),
    StructField("squawk", StringType(), True),
    StructField("spi", StringType(), True),
    StructField("position_source", StringType(), True)
])

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType,
    BooleanType,
    IntegerType
)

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
    StructField("squawk", StringType(), True),
    StructField("spi", BooleanType(), True),
    StructField("position_source", IntegerType(), True)
])

def consolidate_dirty_findings(
    validation_df,
    dirty_results,
    expected_columns
):

    tagged_dfs = []

    for dirty_type, dirty_df in dirty_results:

        if dirty_df is None:
            continue

        if "__row_id" not in dirty_df.columns:
            raise ValueError(
                f"{dirty_type} output is missing __row_id"
            )

        # Duplicate: only row ID and dirty type
        if dirty_type == "DUPLICATE":

            tagged = (
                dirty_df
                .select("__row_id")
                .distinct()
                .withColumn("dirty_type", lit("DUPLICATE"))
                .withColumn("issue", lit(None).cast("string"))
                .withColumn("dirty_column", lit(None).cast("string"))
                .withColumn("dirty_value", lit(None).cast("string"))
            )

        else:

            tagged = dirty_df.select(
                "__row_id",
                *[
                    col(c) if c in dirty_df.columns
                    else lit(None).cast("string").alias(c)
                    for c in ["issue", "dirty_column", "dirty_value"]
                ]
            ).withColumn(
                "dirty_type",
                lit(dirty_type)
            )

        tagged_dfs.append(tagged)

    if not tagged_dfs:
        return None

    combined = functools_reduce(
        lambda a, b: a.unionByName(b),
        tagged_dfs
    )

    # Consolidate findings per original row
    aggregated = (
        combined
        .groupBy("__row_id")
        .agg(
            concat_ws(
                ", ",
                sort_array(collect_set("dirty_type"))
            ).alias("dirty_type"),

            concat_ws(
                " | ",
                collect_set("issue")
            ).alias("issue"),

            concat_ws(
                ", ",
                collect_set("dirty_column")
            ).alias("dirty_column"),

            concat_ws(
                " | ",
                collect_set("dirty_value")
            ).alias("dirty_value")
        )
    )

    result = (
        validation_df
        .join(aggregated, "__row_id", "inner")
        .select(
            *expected_columns,
            "__row_id",
            "dirty_type",
            "issue",
            "dirty_column",
            "dirty_value"
        )
    )

    return result
def process_live_microbatch(batch_df, spark_batch_id):

    source_files = sorted([
        row["source_file"]
        for row in batch_df.select("source_file").distinct().collect()
    ])

    logging.info(
        "LIVE MICRO-BATCH %s: %s source files",
        spark_batch_id,
        len(source_files)
    )

    for source_file in source_files:

        # Generate a deterministic batch ID for this Spark batch/file.
        batch_id = hashlib.sha256(
            f"{source_file}:{spark_batch_id}".encode("utf-8")
        ).hexdigest()

        file_df = None

        try:

            # Isolate individual source file
            file_df = (
                batch_df
                .filter(col("source_file") == source_file)
                .persist(StorageLevel.MEMORY_AND_DISK)
            )

            record_count = file_df.count()

            logging.info(
                "Processing live file: %s | Records: %s | Batch: %s",
                source_file,
                record_count,
                batch_id
            )

            if record_count == 0:
                continue

            # Run existing ETL
            run_streaming_etl_microbatch(
                spark=spark,
                batch_df=file_df,
                batch_id=batch_id,
                expected_types=expected_types,
                jdbc_url=args.postgres_url,
                db_properties={
                    "user": args.postgres_user,
                    "password": args.postgres_password,
                    "driver": "org.postgresql.Driver"
                },
                kafka_bootstrap_servers=args.kafka_bootstrap_servers,
                source_file=source_file,
                allowed_values=allowed_values
            )

            logging.info(
                "LIVE FILE SUCCESS: %s",
                source_file
            )

        except Exception:

            logging.exception(
                "LIVE FILE FAILED: %s",
                source_file
            )

            raise

        finally:

            if file_df is not None:
                file_df.unpersist()



def log_stage_time(stage_name, start_time, batch_id=None):
    elapsed = time.perf_counter() - start_time

    logging.info(
        "[PERFORMANCE] %s completed in %.2f seconds",
        stage_name,
        elapsed
    )

def initialize_iceberg_tables(spark, expected_types):

    # 1. Create namespaces
    for namespace in ["silver", "dirty"]:
        spark.sql(
            f"CREATE NAMESPACE IF NOT EXISTS nessie.{namespace}"
        )

    # 2. Dirty Master business columns stored as STRING
    dirty_business_columns = ",\n".join(
        f"`{field.name}` STRING"
        for field in expected_types.fields
    )

    # 3. Convert PySpark types to Spark SQL types
    def iceberg_type(dtype):
        if isinstance(dtype, StringType):
            return "STRING"
        elif isinstance(dtype, IntegerType):
            return "INT"
        elif isinstance(dtype, LongType):
            return "BIGINT"
        elif isinstance(dtype, FloatType):
            return "FLOAT"
        elif isinstance(dtype, DoubleType):
            return "DOUBLE"
        elif isinstance(dtype, BooleanType):
            return "BOOLEAN"
        elif isinstance(dtype, DateType):
            return "DATE"
        elif isinstance(dtype, TimestampType):
            return "TIMESTAMP"
        else:
            return "STRING"

    # 4. Typed business columns for Silver and Clean
    business_columns = ",\n".join(
        f"`{field.name}` {iceberg_type(field.dataType)}"
        for field in expected_types.fields
    )

    # 7. Silver table with row_hash metadata
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS nessie.silver.streaming_clean (
            {business_columns},
            row_hash STRING,
            batch_id STRING,
            ingested_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(ingested_at))
        LOCATION 's3a://raw-data/Streaming/silver/'
    """)

  

    # 9. Dirty Master table: business columns must be STRING
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS nessie.dirty.dirty_master (
            {dirty_business_columns},
            dirty_record_id STRING,
            row_hash STRING,
            dirty_type STRING,
            dirty_columns STRING,
            dirty_values STRING,
            source_file STRING,
            batch_id STRING,
            logged_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (dirty_type)
        LOCATION 's3a://raw-data/Streaming/dirty/dirty_master/'
    """)

    print("Iceberg tables initialized successfully.")



# =====================================================
# DIRTY LAYER - INVALID DATA STORAGE
# =====================================================

def write_dirty_to_minio(
    dirty_df,
    dirty_type,
    batch_id
):
    if dirty_df is None:
        return

    if dirty_df.isEmpty():
        return

    live_date = datetime.now().strftime("%Y_%m_%d")

    dirty_path = (
        "s3a://raw-data/Streaming/dirty/dirty_master/"

        f"{live_date}/{dirty_type}/"
    )

    (
        dirty_df
        .withColumn("dirty_type", lit(dirty_type))
        .withColumn("batch_id", lit(batch_id))
        .withColumn("logged_at", current_timestamp())
        .write
        .mode("append")
        .parquet(dirty_path)
    )

    print(
        f"Dirty data saved to MinIO: {dirty_path}"
    )



def remove_existing_silver_duplicates(
    df,
    batch_id,
    source_file
):
    target_table = "nessie.silver.streaming_clean"

    business_columns = expected_types.fieldNames()

    # Generate row_hash from business columns
    df = df.withColumn(
        "row_hash",
        sha2(
            to_json(
                struct(*[
                    col(c).cast("string").alias(c)
                    for c in business_columns
                ])
            ),
            256
        )
    )

    # Load existing Silver hashes
    existing_hashes = (
        spark.table(target_table)
        .select("row_hash")
        .where(col("row_hash").isNotNull())
        .dropDuplicates(["row_hash"])
    )

    # Find records already present in Silver
    existing_duplicates = (
        df.join(
            existing_hashes,
            on="row_hash",
            how="left_semi"
        )
        .withColumn("_duplicate_number", lit(1))
        .withColumn(
            "dirty_column",
            lit("ALL_BUSINESS_COLUMNS")
        )
        .withColumn(
            "dirty_value",
            to_json(
                struct(*[
                    col(c).cast("string").alias(c)
                    for c in business_columns
                ])
            )
        )
    )

    if not existing_duplicates.isEmpty():

        write_dirty_to_minio_master(
            dirty_df=existing_duplicates,
            dirty_type="DUPLICATE",
            batch_id=batch_id,
            source_file=source_file,
            expected_columns=business_columns,
            preserve_occurrences=True
        )

    # Keep only records not previously stored in Silver
    new_records = (
        df.join(
            existing_hashes,
            on="row_hash",
            how="left_anti"
        )
    )

    # Explicitly preserve required output columns
    output_columns = business_columns + ["row_hash"]

    new_records = new_records.select(*output_columns)

    logging.info(
        "Silver deduplication output columns: %s",
        new_records.columns
    )

    return new_records


def spark_to_postgres_definition(field):
    name = field.name
    dtype = field.dataType

    if isinstance(dtype, IntegerType):
        sql_type = "INTEGER"
    elif isinstance(dtype, LongType):
        sql_type = "BIGINT"
    elif isinstance(dtype, FloatType):
        sql_type = "REAL"
    elif isinstance(dtype, DoubleType):
        sql_type = "DOUBLE PRECISION"
    elif isinstance(dtype, BooleanType):
        sql_type = "BOOLEAN"
    elif isinstance(dtype, DateType):
        sql_type = "DATE"
    else:
        sql_type = "VARCHAR(255)"

    nullable = "" if field.nullable else "NOT NULL"

    # Optional: choose a primary key for OpenSky
    if name == "icao24":
        nullable += " PRIMARY KEY"

    return f'"{name}" {sql_type} {nullable}'.strip()

def create_daily_clean_table(table_name, expected_types):
    hook = PostgresHook(postgres_conn_id="postgres_default")

    columns = [
        spark_to_postgres_definition(field)
        for field in expected_types.fields
    ]

    create_sql = f"""
    CREATE TABLE IF NOT EXISTS "{table_name}" (
        {", ".join(columns)}
    );
    """
    hook.run(create_sql)

MINIO_BRONZE_PATH = (
    "s3a://raw-data/Streaming/landing_parquet/sales_topic_avro/"
)

def get_source_data(spark, execution_date=None, force_from_raw=False):

    print("Reading source from MinIO landing Parquet...")

    source_df = (
        spark.readStream
        .format("parquet")
        .schema(raw_schema)
        .option("maxFilesPerTrigger", 5000)
        .option("latestFirst", False)
        .load(MINIO_BRONZE_PATH)
    )

    source_df = source_df.withColumn(
        "source_file",
        input_file_name()
    )

    return source_df
    
# -----------------------------
# Regex pattern
# -----------------------------
ALLOWED_PATTERN = re.compile(
    r"^[a-zA-Z0-9\s.,;:()\-_/£$¥₱₩₦₭₮₨₹₡₢₫₲₴₵₸₺₼₾₿]+$"
)

# -----------------------------
# Cleaning functions
# -----------------------------
def strip_currency_symbols(val):
    if isinstance(val, str):
        cleaned = re.sub(r'[€£$¥₱₩₦₭₮₨₹₡₢₫₲₴₵₸₺₼₾₿,]', '', val)
        return cleaned.strip()
    return val

# UDF version for Spark
strip_currency_udf = F.udf(strip_currency_symbols, StringType())

# -----------------------------
# Detect ID column
# -----------------------------
def detect_id_column(df):
    cols = df.columns
    lower_map = {c.lower(): c for c in cols}

    if "icao24" in lower_map:
        return lower_map["icao24"]

    id_candidates = [c for c in cols if c.lower().endswith("_id")]

    if id_candidates:
        return id_candidates[0]

    raise ValueError("❌ No Order ID column detected")


# =====================================================
# MINIO BUCKET AND DATA LAKE FOLDER INITIALIZATION
# =====================================================

MINIO_ENDPOINT = "minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
MINIO_BUCKET = "raw-data"

# =====================================================
# HISTORICAL RECOVERY MANIFEST
# =====================================================


def get_minio_client():
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False
    )

def create_minio_bucket_and_folders():
    client = Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False
    )

    # 1. Create the bucket if it does not exist
    if not client.bucket_exists(MINIO_BUCKET):
        client.make_bucket(MINIO_BUCKET)
        print(f"Created MinIO bucket: {MINIO_BUCKET}")
    else:
        print(f"MinIO bucket already exists: {MINIO_BUCKET}")

    
    # 2. Automatically create the data lake folder prefixes
    folders = [
        "Streaming/silver/",
        "Streaming/dirty/",
        "checkpoints/main_etl/"
    ]


    for folder in folders:
        marker_name = folder + ".folder_marker"

        # Create a marker only if one does not already exist
        try:
            client.stat_object(MINIO_BUCKET, marker_name)
            print(f"Folder already exists: {folder}")

        except Exception:
            client.put_object(
                MINIO_BUCKET,
                marker_name,
                data=__import__("io").BytesIO(b""),
                length=0,
                content_type="application/octet-stream"
            )
            print(f"Created MinIO folder: {folder}")

    print("MinIO data lake folders initialized successfully.")


# Run automatically when the ETL script starts
create_minio_bucket_and_folders()

# -----------------------------
# Transformations (your logic reused)
# -----------------------------
def transform_stream(df):

    # Clean string columns
    for column, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(
                column,
                when(trim(col(column)) == "", None)
                .otherwise(trim(col(column)))
            )

    # Remove currency symbols only if the column exists
    if "Unit_Price" in df.columns:
        df = df.withColumn(
            "Unit_Price",
            strip_currency_udf(col("Unit_Price"))
        )

    if "Total_Amount" in df.columns:
        df = df.withColumn(
            "Total_Amount",
            strip_currency_udf(col("Total_Amount"))
        )

    # Cast numeric fields only if they exist
    if "Quantity" in df.columns:
        df = df.withColumn("Quantity", col("Quantity").cast("int"))

    if "Unit_Price" in df.columns:
        df = df.withColumn("Unit_Price", col("Unit_Price").cast("int"))

    if "Total_Amount" in df.columns:
        df = df.withColumn("Total_Amount", col("Total_Amount").cast("int"))

    return df

# -----------------------------
# Sink to PostgreSQL (foreachBatch)
# -----------------------------
def write_to_postgres(batch_df, batch_id):

    batch_df.write.jdbc(
        url="jdbc:postgresql://postgres:5432/Test_Tb",
        table="orders",
        mode="append",
        properties={
            "user": "postgres",
            "password": "Mics0123",
            "driver": "org.postgresql.Driver"
        }
    )

def write_dirty_to_postgres(
    dirty_df,
    jdbc_url,
    db_properties,
    dirty_type,
    batch_id,
    source_file=None
):

    if dirty_df is None or dirty_df.rdd.isEmpty():
        return

    current_date = datetime.now().strftime("%Y-%m-%d")
    table_name = f'"dirty_{dirty_type}_{current_date}"'

    # Convert complex columns to JSON
    for field in dirty_df.schema.fields:
        if isinstance(field.dataType, (ArrayType, StructType, MapType)):
            dirty_df = dirty_df.withColumn(
                field.name,
                to_json(col(field.name))
            )

    if "dirty_column" not in dirty_df.columns:
        dirty_df = dirty_df.withColumn(
            "dirty_column",
            lit(None).cast("string")
        )

    if "dirty_value" not in dirty_df.columns:
        dirty_df = dirty_df.withColumn(
            "dirty_value",
            lit(None).cast("string")
        )

    dirty_df = (
        dirty_df
        .withColumn("dirty_type", lit(dirty_type))
        .withColumn("batch_id", lit(batch_id))
        .withColumn("source_file", lit(str(source_file)))
        .withColumn("ingested_at", current_timestamp())
    )

    # Remove rows that are identical across ALL columns
    dirty_df = dirty_df.dropDuplicates()

    dirty_df.write \
        .mode("append") \
        .jdbc(
            url=jdbc_url,
            table=table_name,
            properties=db_properties
        )




def log_duplicate_rows(df, expected_types):

    business_cols = expected_types.fieldNames()
    spark = df.sparkSession

    # Generate business-based row hash
    hashed_df = df.withColumn(
        "_duplicate_row_hash",
        sha2(
            to_json(
                struct(*[
                    col(c).cast("string").alias(c)
                    for c in business_cols
                ])
            ),
            256
        )
    )

    # -----------------------------------------
    # 1. Check historical duplicates in Dirty Master
    # -----------------------------------------

    dirty_hashes = (
        spark.table("nessie.dirty.dirty_master")
        .select(col("row_hash").alias("_existing_row_hash"))
        .filter(col("_existing_row_hash").isNotNull())
    )

    # -----------------------------------------
    # 2. Check historical duplicates in Silver
    # -----------------------------------------

    silver_hashes = (
        spark.table("nessie.silver.streaming_clean")
        .select(col("row_hash").alias("_existing_row_hash"))
        .filter(col("_existing_row_hash").isNotNull())
    )

    existing_hashes = (
        dirty_hashes
        .unionByName(silver_hashes)
        .distinct()
    )

    # -----------------------------------------
    # 3. Match current records against history
    # -----------------------------------------

    historical_duplicates = (
        hashed_df
        .join(
            existing_hashes,
            hashed_df["_duplicate_row_hash"]
            == existing_hashes["_existing_row_hash"],
            "left_semi"
        )
        .select("__row_id")
    )

    # -----------------------------------------
    # 4. Detect duplicates inside current file
    # -----------------------------------------

    current_duplicates = (
        hashed_df
        .withColumn(
            "_duplicate_number",
            row_number().over(
                Window.partitionBy("_duplicate_row_hash")
                .orderBy(col("__row_id"))
            )
        )
        .filter(col("_duplicate_number") > 1)
        .select("__row_id")
    )

    # -----------------------------------------
    # 5. Combine all duplicate IDs
    # -----------------------------------------

    duplicate_ids = (
        historical_duplicates
        .unionByName(current_duplicates)
        .distinct()
        .withColumn("dirty_type", lit("DUPLICATE"))
    )

    return duplicate_ids



def log_null_values_to_kafka(batch_df, batch_id, kafka_bootstrap_servers, topic):

    expected_columns = expected_types.fieldNames()

    df = batch_df.select(*[c for c in expected_columns if c in batch_df.columns], "__row_id")

    for col_name in expected_columns:
        if col_name not in df.columns:
            df = df.withColumn(col_name, lit(None))

    df = df.select(*expected_columns, "__row_id")

    null_patterns = ["", "NULL", "null", "none", "NaN", "nan",
                     "Nan", "NA", "N/A", "n/a", "na"]

    for column, dtype in df.dtypes:

        if dtype == "string":

            df = df.withColumn(
                column,
                when(
                    trim(col(column)).isin(null_patterns),
                    None
                ).otherwise(
                    trim(col(column))
                )
            )

    # Add initial value:
    if expected_columns:
        null_condition = functools_reduce(
            lambda a, b: a | b,
            [col(c).isNull() for c in expected_columns]
        )
    else:
        null_condition = lit(False)

    null_rows = df.filter(null_condition)

    null_rows = null_rows.withColumn(
        "dirty_column",
        concat_ws(
            ",",
            *[
                when(col(c).isNull(), lit(c))
                for c in expected_columns
            ]
        )
    ).withColumn(
        "dirty_value",
        lit("NULL")
    )

    null_rows = null_rows.select(*expected_columns, "__row_id", "dirty_column", "dirty_value")

    # ✅ Convert row to JSON
    kafka_df = null_rows.selectExpr(
        "to_json(struct(*)) AS value"
    )

    # ✅ Write to Kafka
    kafka_df.write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
        .option("topic", topic) \
        .save()
    clean_df = df.filter(~null_condition)

    return {
        "clean_df": clean_df,
         "dirty_df": null_rows
        
    }
def log_negative_values_to_kafka(
    batch_df,
    batch_id,
    kafka_bootstrap_servers,
    topic,
    source_file,
    project_name
):

    expected_columns = expected_types.fieldNames()

    df = batch_df.select(*[c for c in expected_columns if c in batch_df.columns], "__row_id")

    # Add missing columns
    for col_name in expected_columns:
        if col_name not in df.columns:
            df = df.withColumn(col_name, lit(None))

    df = df.select(*expected_columns, "__row_id")

    # Automatically detect numeric columns from expected schema
    numeric_types = (
        IntegerType,
        LongType,
        FloatType,
        DoubleType
    )

    numeric_cols = [
        field.name
        for field in expected_types.fields
        if isinstance(field.dataType, numeric_types)
    ]

    if not numeric_cols:
        return {
            "clean_df": df,
            "dirty_df": None
        }

    # Detect values <= 0
    negative_condition = functools_reduce(
        lambda a, b: a | b,
        [
            (col(c).cast("double") <= 0)
            for c in numeric_cols
        ]
    )

    negative_rows = (
        df.filter(negative_condition)
        .withColumn(
            "dirty_column",
            concat_ws(
                ",",
                *[
                    when(col(c).cast("double") <= 0, lit(c))
                    for c in numeric_cols
                ]
            )
        )
        .withColumn(
            "dirty_value",
            concat_ws(
                ",",
                *[
                    when(col(c).cast("double") <= 0, col(c).cast("string"))
                    for c in numeric_cols
                ]
            )
        )
    )

    negative_rows = negative_rows.select(
        *expected_columns,
        "__row_id",
        "dirty_column",
        "dirty_value"
    )

    kafka_ready_df = negative_rows.select([
        col(c).cast("string").alias(c)
        for c in negative_rows.columns
    ])

    kafka_df = kafka_ready_df.selectExpr(
        "to_json(struct(*)) AS value"
    )

    kafka_df.write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
        .option("topic", topic) \
        .save()

    clean_df = df.filter(~negative_condition)

    return {
        "clean_df": clean_df,
        "dirty_df": negative_rows
    }

REPLACEMENT_CHAR = "\uFFFD"

SPECIAL_CHARS = {
    "\ufeff": "BOM/zero-width no-break space",
    "\u200b": "zero-width space",
    "\u200c": "zero-width non-joiner",
    "\u200d": "zero-width joiner",
    "\u2060": "word joiner",
    "\u202e": "right-to-left override",
    "\u202a": "left-to-right embedding",
    "\u202b": "right-to-left embedding",
    "\u00a0": "non-breaking space",
}

ALL_REPLACEMENT_CHARS = {REPLACEMENT_CHAR} | set(SPECIAL_CHARS.keys())

def detect_special_chars_to_kafka(
    batch_df,
    batch_id,
    kafka_bootstrap_servers,
    topic,
    source_file,
    customer_id_col,
    skip_columns=None
):

    skip_columns = skip_columns or []
    expected_columns = expected_types.fieldNames()

    df = batch_df.select(*[c for c in expected_columns if c in batch_df.columns], "__row_id")

    for col_name in expected_columns:
        if col_name not in df.columns:
            df = df.withColumn(col_name, lit(None))

    df = df.select(*expected_columns, "__row_id")

    allowed_pattern = r"^(?:[a-zA-Z0-9\s.,;:()_/]|(?<!\s)-(?!\s))+$"
    edge_pattern = r"^[^a-zA-Z0-9]|[^a-zA-Z0-9]$"
    special_pattern = "[" + "".join(ALL_REPLACEMENT_CHARS) + "]"

    issue_exprs = []
    bad_value_exprs = []

    # Automatically get only StringType columns
    string_columns = [
        field.name
        for field in expected_types.fields
        if isinstance(field.dataType, StringType)
    ]

    for column in string_columns:

        if column in skip_columns:
            continue

        string_col = col(column)

        special_cond = string_col.rlike(special_pattern)
        edge_cond = string_col.rlike(edge_pattern)
        invalid_cond = ~string_col.rlike(allowed_pattern)

        any_issue = special_cond | edge_cond | invalid_cond

        issue_exprs.append(
            when(special_cond, lit(f"Contains special char in {column}"))
            .when(edge_cond, lit(f"Invalid leading/trailing char in {column}"))
            .when(invalid_cond, lit(f"Invalid characters in {column}"))
        )

        bad_value_exprs.append(
            when(any_issue, string_col)
        )

    df_with_issues = (
        df
        .withColumn("issue_array", array(*issue_exprs))
        .withColumn("bad_value_array", array(*bad_value_exprs))
        .withColumn(
            "issue",
            expr("concat_ws(' | ', filter(issue_array, x -> x is not null))")
        )
        .withColumn(
            "bad_value",
            expr("concat_ws(' | ', filter(bad_value_array, x -> x is not null))")
        )
    ).persist(StorageLevel.MEMORY_AND_DISK)

    bad_df = (
        df_with_issues
        .filter(col("issue") != "")
        .withColumn(
            "dirty_column",
            concat_ws(
                ", ",
                *[
                    when(
                        col(c).isNotNull() &
                        (
                            col(c).rlike(special_pattern) |
                            col(c).rlike(edge_pattern) |
                            (~col(c).rlike(allowed_pattern))
                        ),
                        lit(c)
                    )
                    for c in string_columns
                    if c not in skip_columns
                ]
            )
        )
        .withColumn("dirty_value", col("bad_value"))
    )

    bad_df = bad_df.select(
        *expected_columns,
        "__row_id",
        "dirty_column",
        "dirty_value"
    )

    # Cast all to string (Kafka-safe)
    kafka_ready_df = bad_df.select([
        col(c).cast("string").alias(c) for c in bad_df.columns
    ])

    # Convert to Kafka format
    kafka_df = kafka_ready_df.selectExpr(
        "to_json(struct(*)) AS value"
    )

    # Write to Kafka
    kafka_df.write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
        .option("topic", topic) \
        .save()
    
    clean_df = df_with_issues.filter(
        (col("issue").isNull()) |
        (col("issue") == "")
    ).select(*expected_columns)

    return {
        "clean_df": clean_df,
        "dirty_df": bad_df,
        "validation_cache": df_with_issues
        
    }

def detect_typos_to_kafka(
    spark_df,
    batch_id,
    kafka_bootstrap_servers,
    topic,
    expected_types,
    source_file,
    allowed_values=None,
    customer_id_col=None,
    max_distance=2
):

    if allowed_values is None:
        allowed_values = {}

    df = spark_df

    # Normalize column names
    for c in df.columns:
        df = df.withColumnRenamed(c, c.strip())

    dirty_dfs = []

    for field in expected_types.fields:
        col_name = field.name

        if isinstance(field.dataType, StringType) and col_name in allowed_values:

            valid_values = allowed_values[col_name]

            for valid in valid_values:

                condition = (
                    (col(col_name).isNotNull()) &
                    (levenshtein(lower(col(col_name)), lit(valid.lower())) <= max_distance) &
                    (lower(col(col_name)) != lit(valid.lower()))
                )

                typo_df = df.filter(condition).withColumn(
                    "dirty_column", lit(col_name)
                ).withColumn(
                    "dirty_value", col(col_name).cast("string")
                )

                dirty_dfs.append(typo_df)

    if not dirty_dfs:
        return

    # Union all typo detections
    final_dirty_df = dirty_dfs[0]
    for d in dirty_dfs[1:]:
        final_dirty_df = final_dirty_df.unionByName(d, allowMissingColumns=True)

    final_dirty_df = final_dirty_df.dropDuplicates()

    # -------------------------------
    # Cast all columns to string
    # -------------------------------
    kafka_ready_df = final_dirty_df.select([
        col(c).cast("string").alias(c) for c in final_dirty_df.columns
    ])

    # -------------------------------
    # Kafka format
    # -------------------------------
    kafka_df = kafka_ready_df.selectExpr(
        "to_json(struct(*)) AS value"
    )

    # -------------------------------
    # Write to Kafka
    # -------------------------------
    kafka_df.write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
        .option("topic", topic) \
        .save()
    return {
        "clean_df": df,          # or spark_df if unchanged
        "dirty_df": final_dirty_df
    }
    
allowed_values = {
    "Region": ["North", "South", "East", "West"],
    "Payment_Method": ["Cash", "Card", "Online"]
}


def clean_and_capitalize_ids_to_kafka(
    spark_df,
    batch_id,
    kafka_bootstrap_servers,
    topic,
    id_columns=None
):

    if id_columns is None:
        id_columns = []

    df = spark_df

    for col_name in id_columns:

        if col_name not in df.columns:
            continue

        cleaned_col = upper(
            regexp_replace(
                trim(col(col_name).cast("string")),
                r"\s+",
                " "
            )
        )

        df = df.withColumn(
            col_name,
            when(
                col(col_name).isNull() |
                lower(trim(col(col_name).cast("string"))).isin(
                    "", "null", "none", "nan"
                ),
                lit(None)
            ).otherwise(cleaned_col)
        )

    return df
    
def clean_and_capitalize_strings_to_kafka(
    spark_df,
    batch_id,
    kafka_bootstrap_servers,
    topic,
    skip_columns=None,
    id_columns=None
):

    if id_columns is None:
        id_columns = []

    if skip_columns is None:
        skip_columns = [
            field.name
            for field in expected_types.fields
            if not isinstance(field.dataType, StringType)
        ]

    # Also skip the ID columns
    skip_columns = set(skip_columns) | set(id_columns)

    df = spark_df

    string_columns = [
        field.name
        for field in df.schema.fields
        if isinstance(field.dataType, StringType)
    ]

    for col_name in string_columns:

        if col_name in skip_columns:
            continue

        cleaned_col = initcap(
            regexp_replace(
                trim(col(col_name)),
                r"\s+",
                " "
            )
        )

        df = df.withColumn(
            col_name,
            when(
                col(col_name).isNull() |
                lower(trim(col(col_name))).isin(
                    "", "null", "none", "nan"
                ),
                lit(None)
            ).otherwise(cleaned_col)
        )

    return df

# =========================
# 1. Logging Setup (unchanged)
# =========================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

# =========================
# 2. Kafka Connection Config
# =========================
KAFKA_CONFIG = {
    "bootstrap_servers": "kafka:9092",  # replace with your cluster
    "client_id": "data-quality-streaming",
    "acks": "all",
    "retries": 3,
    "linger_ms": 5
}

POSTGRES_CONFIG = {
    "url": f"jdbc:postgresql://postgres:5432/Test_Tb",
    "properties": {
        "user": "postgres",
        "password": "Mics0123",
        "driver": "org.postgresql.Driver"
    }
}
# Example topic registry (optional but recommended)
KAFKA_TOPICS = {
    "null_values": "dirty-null-values",
    "negatives": "dirty-negative-values",
    "typos": "dirty-typos",
    "special_chars": "dirty-special-chars",
    "region_conflicts": "dirty-region-conflicts",
    "bigint_errors": "dirty-bigint-values",
    "string_cleaning": "string-cleaning-audit"
}

def log_audit_to_kafka(
    username,
    action,
    table_name,
    details,
    kafka_bootstrap_servers,
    topic
):

    try:
        audit_event = {
            "username": username,
            "action": action,
            "table_name": table_name,
            "details": details,
            "logged_at": datetime.now().isoformat()
        }

        # Convert to Spark DataFrame
        audit_df = spark.createDataFrame([audit_event])

        kafka_df = audit_df.selectExpr(
            "CAST(null AS STRING) AS key",
            "to_json(struct(*)) AS value"
        )

        kafka_df.write \
            .format("kafka") \
            .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
            .option("topic", topic) \
            .save()

    except Exception as e:
        logging.warning(f"⚠️ Kafka audit log failed: {e}")


def emit_audit_event(
    kafka_bootstrap_servers,
    topic,
    action,
    table_name,
    status,
    source_file
):
    event = {
        "action": action,
        "table_name": table_name,
        "status": status,
        "source_file": source_file,
        "logged_at": datetime.now().isoformat()
    }

    df = spark.createDataFrame([event])

    kafka_df = df.selectExpr(
        "CAST(null AS STRING) AS key",
        "to_json(struct(*)) AS value"
    )

    kafka_df.write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
        .option("topic", topic) \
        .save()

def emit_dirty_type_schema_event(
    table_name,
    columns,
    kafka_bootstrap_servers,
    topic
):

    try:
        schema_event = {
            "event_type": "DIRTY_TYPE_SCHEMA",
            "table_name": table_name,
            "columns": list(columns),
            "logged_at": datetime.now().isoformat()
        }

        df = spark.createDataFrame([schema_event])

        kafka_df = df.selectExpr(
            "CAST(null AS STRING) AS key",
            "to_json(struct(*)) AS value"
        )

        kafka_df.write \
            .format("kafka") \
            .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
            .option("topic", topic) \
            .save()

    except Exception as e:
        logging.warning(f"⚠️ Schema event failed: {e}")

def fix_data_types_with_kafka_logging(
    spark,
    df,
    expected_types,
    customer_id_col,
    kafka_bootstrap_servers,
    topic,
    source_file,
    skip_string_check_cols=None
):
    dirty_exprs = []

    if skip_string_check_cols is None:
        skip_string_check_cols = [
            field.name
            for field in expected_types.fields
            if not isinstance(field.dataType, StringType)
        ]

    working_df = df

    # Keep a reference to the untouched base dataframe
    base_df = df

    for field in expected_types.fields:
        col_name = field.name
        dtype = field.dataType

        # Keep original values for debugging/logging
        df = df.withColumn(f"{col_name}_original", col(col_name))
        original_col = col(f"{col_name}_original")

        dirty_col = None

        # ---------------- DATE ----------------
        if isinstance(dtype, DateType):
            parsed_date = coalesce(
                to_date(original_col.cast("string"), "yyyy-MM-dd"),
                to_date(original_col.cast("string"), "dd-MM-yyyy"),
                to_date(original_col.cast("string"), "MM-dd-yyyy"),
                to_date(original_col.cast("string"), "yyyy/MM/dd"),
                to_date(original_col.cast("string"), "dd/MM/yyyy"),
                to_date(original_col.cast("string"), "MM/dd/yyyy"),
                to_date(original_col.cast("string"), "yyyyMMdd")
            )
            dirty_col = when(
                original_col.isNotNull() & parsed_date.isNull(),
                struct(
                    lit(col_name).alias("column"),
                    original_col.cast("string").alias("value"),
                    lit("INVALID_DATE").alias("error_type")
                )
            )

        # ---------------- INTEGER ----------------
        elif isinstance(dtype, (IntegerType, LongType)):
            numeric_pattern = r'^-?\d+$'

            dirty_col = when(
                original_col.isNotNull() &
                (~original_col.cast("string").rlike(numeric_pattern)),
                struct(
                    lit(col_name).alias("column"),
                    original_col.cast("string").alias("value"),
                    lit("INVALID_INTEGER").alias("error_type")
                )
            )

        # ---------------- FLOAT / DOUBLE ----------------
        elif isinstance(dtype, (FloatType, DoubleType)):
            float_pattern = r'^-?\d+(\.\d+)?([eE][+-]?\d+)?$'
            dirty_col = when(
                original_col.isNotNull() &
                (~regexp_replace(original_col.cast("string"), r"[$,]", "").rlike(float_pattern)),
                struct(
                    lit(col_name).alias("column"),
                    original_col.cast("string").alias("value"),
                    lit("INVALID_FLOAT").alias("error_type")
                )
            )

        # ---------------- STRING ----------------
        elif isinstance(dtype, StringType):

            # Skip validation for selected columns
            if col_name in skip_string_check_cols:
                dirty_col = lit(None)

            else:
                numeric_pattern = r'^[0-9]+(\.[0-9]+)?$'

                dirty_col = when(
                    original_col.isNotNull() & original_col.cast("string").rlike(numeric_pattern),
                    struct(
                        lit(col_name).alias("column"),
                        original_col.cast("string").alias("value"),
                        lit("STRING_NUMERIC_MIX").alias("error_type")
                    )
                )
        else:
            dirty_col = lit(None)

        dirty_exprs.append(dirty_col)

    # Attach the evaluated arrays to the tracking DF
    tracking_df = df.withColumn("dirty_array", array(*dirty_exprs))
    tracking_df = tracking_df.withColumn("dirty_array", expr("filter(dirty_array, x -> x is not null)"))

    # Safe check: Check if ANY row has an item in its dirty array
    # This prevents running explode() globally on empty data
    has_dirty_rows = tracking_df.filter(expr("size(dirty_array) > 0")).limit(1).count() > 0

    if not has_dirty_rows:
        clean_df = working_df
        dirty_df = None
    else:
        # Isolate and explode only rows that actually contain dirty elements
        dirty_df = tracking_df.filter(
            expr("size(dirty_array) > 0")
        )

        dirty_df = (
            dirty_df
            .withColumn(
                "dirty_column",
                expr("concat_ws(',', transform(dirty_array, x -> x.column))")
            )
            .withColumn(
                "dirty_value",
                expr("concat_ws(',', transform(dirty_array, x -> x.value))")
            )
        )
        # keep only original columns
        dirty_df = dirty_df.select(
            *expected_types.fieldNames(),
            "__row_id",
            "dirty_column",
            "dirty_value"
            
        )

        # Kafka-safe strings
        kafka_ready_df = dirty_df.select([
            col(c).cast("string").alias(c)
            for c in dirty_df.columns
        ])

        kafka_df = kafka_ready_df.selectExpr(
            "to_json(struct(*)) AS value"
        )

        kafka_df.write \
            .format("kafka") \
            .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
            .option("topic", topic) \
            .save()

        # Safely eject dirty identifiers using a guaranteed column matching strategy
        clean_df = tracking_df.filter(
            expr("size(dirty_array) = 0")
        )

    # -------------------------------
    # TYPE CASTING FOR CLEAN DATA
    # -------------------------------
    for field in expected_types.fields:
        col_name = field.name
        dtype = field.dataType

        if col_name in clean_df.columns:
            if isinstance(dtype, DateType):
                clean_df = clean_df.withColumn(
                    col_name,
                    expr(f"""
                    coalesce(
                        to_date({col_name}, "yyyy-MM-dd"),
                        to_date({col_name}, "dd-MM-yyyy"),
                        to_date({col_name}, "MM-dd-yyyy"),
                        to_date({col_name}, "yyyy/MM/dd"),
                        to_date({col_name}, "dd/MM/yyyy"),
                        to_date({col_name}, "MM/dd/yyyy"),
                        to_date({col_name}, "yyyyMMdd")
                    )
                    """)
                )
            elif isinstance(dtype, IntegerType):
                clean_df = clean_df.withColumn(col_name, expr(f"cast({col_name} as INT)"))
            elif isinstance(dtype, FloatType):
                clean_df = clean_df.withColumn(col_name, expr(f"cast({col_name} as FLOAT)"))
            elif isinstance(dtype, DoubleType):
                clean_df = clean_df.withColumn(col_name, expr(f"cast({col_name} as DOUBLE)"))
            else:
                clean_df = clean_df.withColumn(col_name, col(col_name).cast(dtype))
        else:
            clean_df = clean_df.withColumn(col_name, lit(None).cast(dtype))

    # Clean up schema mapping to target expectations
    clean_df = clean_df.select(*[f.name for f in expected_types.fields])

    return {
        "clean_df": clean_df,
        "dirty_df": dirty_df if has_dirty_rows else None
    }

def enforce_expected_schema(df, expected_types):

    for field in expected_types.fields:

        col_name = field.name
        dtype = field.dataType

        if col_name in df.columns:
            df = df.withColumn(col_name, col(col_name).cast(dtype))
        else:
            df = df.withColumn(col_name, lit(None).cast(dtype))

    # Ensure strict ordering
    df = df.select(*[f.name for f in expected_types.fields])

    return df


def write_dirty_to_minio_master(
    dirty_df,
    dirty_type=None,
    batch_id=None,
    source_file=None,
    expected_columns=None,
    preserve_occurrences=False
):

    target_table = "nessie.dirty.dirty_master"

    if dirty_df is None:
        return

    # Generate unique ID for each dirty occurrence
    dirty_df = dirty_df.withColumn(
        "dirty_record_id",
        F.expr("uuid()")
    )

    if expected_columns is None:
        expected_columns = expected_types.fieldNames()

    # Ensure business columns exist
    for c in expected_columns:
        if c not in dirty_df.columns:
            dirty_df = dirty_df.withColumn(
                c,
                lit(None).cast("string")
            )
        else:
            dirty_df = dirty_df.withColumn(
                c,
                col(c).cast("string")
            )

    # Determine dirty type
    if "dirty_type" not in dirty_df.columns:
        dirty_df = dirty_df.withColumn(
            "dirty_type",
            lit(dirty_type or "UNKNOWN")
        )

    # Preserve validation details
    if "dirty_column" in dirty_df.columns:
        dirty_df = dirty_df.withColumn(
            "dirty_columns",
            col("dirty_column").cast("string")
        )
    elif "dirty_columns" not in dirty_df.columns:
        dirty_df = dirty_df.withColumn(
            "dirty_columns",
            lit(None).cast("string")
        )

    if "dirty_value" in dirty_df.columns:
        dirty_df = dirty_df.withColumn(
            "dirty_values",
            col("dirty_value").cast("string")
        )
    elif "dirty_values" not in dirty_df.columns:
        dirty_df = dirty_df.withColumn(
            "dirty_values",
            lit(None).cast("string")
        )

    # DUPLICATE-ONLY: metadata details must remain NULL
    dirty_df = (
        dirty_df
        .withColumn(
            "dirty_columns",
            when(
                col("dirty_type") == "DUPLICATE",
                lit(None).cast("string")
            ).otherwise(col("dirty_columns"))
        )
        .withColumn(
            "dirty_values",
            when(
                col("dirty_type") == "DUPLICATE",
                lit(None).cast("string")
            ).otherwise(col("dirty_values"))
        )
    )

    # Generate row hash
    dirty_df = dirty_df.withColumn(
        "row_hash",
        sha2(
            to_json(
                struct(*[
                    col(c).alias(c)
                    for c in expected_columns
                ])
            ),
            256
        )
    )

    # Additional metadata
    dirty_df = (
        dirty_df
        .withColumn("source_file", lit(str(source_file)))
        .withColumn("batch_id", lit(str(batch_id)))
        .withColumn("logged_at", current_timestamp())
    )

    master_columns = expected_columns + [
        "dirty_record_id",
        "row_hash",
        "dirty_type",
        "dirty_columns",
        "dirty_values",
        "source_file",
        "batch_id",
        "logged_at"
    ]

    dirty_master_df = dirty_df.select(*master_columns)

    dirty_master_df.write \
        .format("iceberg") \
        .mode("append") \
        .saveAsTable(target_table)

    logging.info(
        "Inserted %s %s records into Dirty Master.",
        dirty_master_df.count(),
        dirty_type or "consolidated"
    )

def run_streaming_etl_microbatch(
    spark,
    batch_df,
    batch_id,
    expected_types,
    jdbc_url,
    db_properties,
    kafka_bootstrap_servers,
    source_file,
    allowed_values
):

    # =====================================================
    # CACHE INCOMING MICROBATCH
    # =====================================================

    cached_batch = batch_df.persist(
        StorageLevel.MEMORY_AND_DISK
    )
    validation_cache = None

    live_date = datetime.now().strftime("%Y_%m_%d")
    main_table_name = f"clean_flights_{live_date}"

    try:

        # =====================================================
        # 1. COUNT RECORDS ONLY ONCE
        # =====================================================

        raw_count = cached_batch.count()

        logging.info(
            "Microbatch %s started with %s raw records.",
            batch_id,
            raw_count
        )

        if raw_count == 0:
            logging.info(
                "Microbatch %s is empty. Skipping.",
                batch_id
            )
            return

        # =====================================================
        # 2. BASIC CLEANING
        # =====================================================

        customer_id_col = detect_id_column(cached_batch)

        id_cols = ["icao24", "callsign"]

        df = clean_and_capitalize_ids_to_kafka(
            spark_df=cached_batch,
            batch_id=batch_id,
            kafka_bootstrap_servers=kafka_bootstrap_servers,
            topic="id-cleaning-audit",
            id_columns=id_cols
        )

        df = clean_and_capitalize_strings_to_kafka(
            spark_df=df,
            batch_id=batch_id,
            kafka_bootstrap_servers=kafka_bootstrap_servers,
            topic="string-cleaning-audit",
            id_columns=id_cols
        )

        # =====================================================
        # 4. ASSIGN ORIGINAL ROW ID
        # =====================================================

        expected_columns = expected_types.fieldNames()

        validation_df = (
            df
            .withColumn(
                "__row_id",
                monotonically_increasing_id()
            )
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        dirty_results = []

        try:

            # =================================================
            # 5. DUPLICATE DETECTION
            # =================================================

            duplicate_dirty = log_duplicate_rows(
                df=validation_df,
                expected_types=expected_types
            )

            dirty_results.append((
                "DUPLICATE",
                duplicate_dirty
            ))

            # =================================================
            # 6. TYPE CONVERSION
            # =================================================

            result = fix_data_types_with_kafka_logging(
                spark,
                validation_df,
                expected_types,
                customer_id_col,
                kafka_bootstrap_servers,
                "dirty-type-events",
                source_file
            )

            dirty_results.append((
                "TYPE_CONVERSION",
                result["dirty_df"]
            ))

            # =================================================
            # 7. NULL VALUE
            # =================================================

            result = log_null_values_to_kafka(
                batch_df=validation_df,
                batch_id=batch_id,
                kafka_bootstrap_servers=kafka_bootstrap_servers,
                topic="dirty-null-values"
            )

            dirty_results.append((
                "NULL_VALUE",
                result["dirty_df"]
            ))

            # =================================================
            # 8. NEGATIVE VALUE
            # =================================================

            result = log_negative_values_to_kafka(
                batch_df=validation_df,
                batch_id=batch_id,
                kafka_bootstrap_servers=kafka_bootstrap_servers,
                topic="dirty-negative-values",
                source_file=source_file,
                project_name="sales_etl"
            )

            dirty_results.append((
                "NEGATIVE_VALUE",
                result["dirty_df"]
            ))

            # =================================================
            # 9. SPECIAL CHARACTER
            # =================================================

            result = detect_special_chars_to_kafka(
                batch_df=validation_df,
                batch_id=batch_id,
                kafka_bootstrap_servers=kafka_bootstrap_servers,
                topic="dirty-special-chars",
                source_file=source_file,
                customer_id_col=customer_id_col,
                skip_columns=None
            )

            validation_cache = result["validation_cache"]

            dirty_results.append((
                "SPECIAL_CHARACTER",
                result["dirty_df"]
            ))

            # =================================================
            # 10. CONSOLIDATE ALL DIRTY FINDINGS
            # =================================================

            consolidated_dirty = consolidate_dirty_findings(
                validation_df=validation_df,
                dirty_results=dirty_results,
                expected_columns=expected_columns
            )

            # =================================================
            # 11. SINGLE DIRTY MASTER WRITE
            # =================================================

            if consolidated_dirty is not None:

                write_dirty_to_minio_master(
                    dirty_df=consolidated_dirty,
                    batch_id=batch_id,
                    source_file=source_file,
                    expected_columns=expected_columns
                )

                # Remove all dirty rows from Silver
                dirty_ids = (
                    consolidated_dirty
                    .select("__row_id")
                    .distinct()
                )

                df = (
                    validation_df
                    .join(
                        dirty_ids,
                        "__row_id",
                        "left_anti"
                    )
                    .drop("__row_id")
                )

            else:

                df = validation_df.drop("__row_id")

        finally:

            validation_df.unpersist()

        
        # ==========================================
        # FINAL SILVER DATA LOAD
        # ==========================================

        stage_start = time.perf_counter()

        df = enforce_expected_schema(df, expected_types)

        df = remove_existing_silver_duplicates(
            df=df,
            batch_id=batch_id,
            source_file=source_file
        )

        silver_df = (
            df
            .withColumn("batch_id", lit(str(batch_id)))
            .withColumn("ingested_at", current_timestamp())
        )

        # Verify required Silver columns
        required_columns = [
            *expected_types.fieldNames(),
            "row_hash",
            "batch_id",
            "ingested_at"
        ]

        missing_columns = [
            c for c in required_columns
            if c not in silver_df.columns
        ]

        if missing_columns:
            raise RuntimeError(
                f"Silver schema mismatch. Missing columns: {missing_columns}"
            )

        # Explicit output ordering
        silver_df = silver_df.select(*required_columns)

        logging.info(
            "FINAL SILVER SCHEMA: %s",
            silver_df.columns
        )

        silver_df.printSchema()

        silver_df.write \
            .format("iceberg") \
            .mode("append") \
            .saveAsTable("nessie.silver.streaming_clean")

        log_stage_time(
            "SILVER DEDUPLICATION + ICEBERG WRITE",
            stage_start,
            batch_id
        )


        # =====================================================
        # 10. AUDIT SUCCESS
        # =====================================================

        emit_audit_event(
            kafka_bootstrap_servers,
            "audit-events",
            "INSERT",
            "nessie.silver.streaming_clean",
            "ETL_SUCCESS",
            source_file
        )

        logging.info(
            "Microbatch %s completed successfully.",
            batch_id
        )

    except Exception as e:

        logging.exception(
            "ETL failed for microbatch %s: %s",
            batch_id,
            str(e)
        )

        emit_audit_event(
            kafka_bootstrap_servers,
            "audit-events",
            "ROLLBACK",
            main_table_name,
            str(e),
            source_file
        )

        raise

    finally:

        # =====================================================
        # RELEASE CACHED MICROBATCH
        # =====================================================
        if validation_cache is not None:
            validation_cache.unpersist()

        cached_batch.unpersist()

        logging.info(
            "Released cached data for microbatch %s.",
            batch_id
        )


# =====================================================
# INITIALIZE ICEBERG
# =====================================================

initialize_iceberg_tables(
    spark,
    expected_types
)

# =====================================================
# CONTINUOUS LIVE STREAMING
# =====================================================

logging.info("EXECUTION MODE: LIVE STREAMING")

streaming_df = get_source_data(
    spark,
    execution_date=datetime.now(),
    force_from_raw=False
)

query = (
    streaming_df.writeStream

    .foreachBatch(
        lambda df, batch_id: process_live_microbatch(
            batch_df=df,
            spark_batch_id=batch_id
        )
    )

    .trigger(
        processingTime="30 seconds"
    )

    .option(
        "checkpointLocation",
        "s3a://raw-data/checkpoints/parquet_file_stream_v1/"
    )

    .start()
)

query.awaitTermination()
