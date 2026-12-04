"""
AWS Glue PySpark ETL job: Telecom CDR Bronze -> Silver + rejected records.

Run as a standard AWS Glue Spark ETL job (not an Interactive Session).

Before running:
1. Replace BUCKET_NAME below with your actual S3 bucket name.
2. Confirm the three Bronze folders contain the expected CSV files.
3. Give the Glue job role read access to Bronze and write access to Silver.

This version hardcodes S3 paths in the script, so only JOB_NAME is required
as a Glue job parameter.
"""

import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# =============================================================================
# 0. S3 CONFIGURATION: CHANGE ONLY BUCKET_NAME TO YOUR REAL BUCKET NAME
# =============================================================================
BUCKET_NAME = "etail-team-project-komal-2026"

CDR_SOURCE = f"s3://{BUCKET_NAME}/Bronze/cdr_raw/"
CUSTOMER_SOURCE = f"s3://{BUCKET_NAME}/Bronze/customer_master_raw/"
TOWER_SOURCE = f"s3://{BUCKET_NAME}/Bronze/tower_master_raw/"

SILVER_TARGET = f"s3://{BUCKET_NAME}/silver/cdr_cleaned/"
REJECTED_TARGET = f"s3://{BUCKET_NAME}/silver/rejected_records/"

PHONE_REGEX = r"^[0-9]{10}$"
REVENUE_PER_SEC = 0.025


# =============================================================================
# 1. GLUE JOB INITIALIZATION
# =============================================================================
args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glue_context = GlueContext(sc)
spark = glue_context.spark_session

job = Job(glue_context)
job.init(args["JOB_NAME"], args)

spark.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")
spark.conf.set("spark.sql.ansi.enabled", "false")


def read_csv(path):
    """Read CSV columns as strings to preserve phone numbers and identifiers."""
    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "PERMISSIVE")
        .option("quote", '"')
        .option("escape", '"')
        .csv(path)
    )


def require_columns(df, required, dataset_name):
    missing = [name for name in required if name not in df.columns]
    if missing:
        raise ValueError(
            f"{dataset_name} is missing required columns: {missing}. "
            f"Found columns: {df.columns}"
        )


def clean_phone(column_name):
    """Trim and remove spaces/hyphens without changing country codes."""
    return F.regexp_replace(
        F.trim(F.col(column_name).cast("string")),
        r"[\s-]",
        ""
    )


def parse_timestamp(column_name):
    """Try the timestamp/date formats expected in the source CSV."""
    raw = F.trim(F.col(column_name))
    formats = [
        "yyyy-MM-dd HH:mm:ss",
        "yyyy-MM-dd'T'HH:mm:ss",
        "dd-MM-yyyy HH:mm:ss",
        "dd/MM/yyyy HH:mm:ss",
        "MM/dd/yyyy HH:mm:ss",
        "yyyy-MM-dd",
        "dd-MM-yyyy",
        "dd/MM/yyyy",
    ]
    return F.coalesce(*[F.to_timestamp(raw, fmt) for fmt in formats])


# =============================================================================
# 2. EXTRACT: READ THE THREE BRONZE DATASETS
# =============================================================================
print("Reading Bronze source files...")
cdr_raw = read_csv(CDR_SOURCE)
customer_raw = read_csv(CUSTOMER_SOURCE)
tower_raw = read_csv(TOWER_SOURCE)

require_columns(
    cdr_raw,
    ["CallID", "Caller", "Receiver", "Duration", "CallType", "TowerID", "Timestamp"],
    "CDR source",
)
require_columns(
    customer_raw,
    ["PhoneNumber", "CustomerName", "PlanType"],
    "Customer Master source",
)
require_columns(
    tower_raw,
    ["TowerID", "Region", "City"],
    "Tower Master source",
)


# =============================================================================
# 3. CLEAN CUSTOMER AND TOWER MASTER DATA BEFORE JOINING
# =============================================================================
customer = (
    customer_raw
    .select(
        clean_phone("PhoneNumber").alias("customer_phone"),
        F.trim(F.col("CustomerName")).alias("customer_name"),
        F.trim(F.col("PlanType")).alias("plan_type"),
    )
    .filter(
        F.col("customer_phone").isNotNull()
        & (F.col("customer_phone") != "")
        & F.col("customer_phone").rlike(PHONE_REGEX)
    )
    # Assumes one master record per phone number.
    .dropDuplicates(["customer_phone"])
)

tower = (
    tower_raw
    .select(
        F.trim(F.col("TowerID")).alias("tower_id"),
        F.trim(F.col("Region")).alias("tower_region"),
        F.trim(F.col("City")).alias("tower_city"),
    )
    .filter(
        F.col("tower_id").isNotNull()
        & (F.col("tower_id") != "")
    )
    # Assumes one master record per TowerID.
    .dropDuplicates(["tower_id"])
)


# =============================================================================
# 4. STANDARDIZE CDR FIELDS AND DEDUPLICATE BY CALLID
# =============================================================================
cdr = cdr_raw.select(
    F.trim(F.col("CallID")).alias("call_id"),
    clean_phone("Caller").alias("caller"),
    clean_phone("Receiver").alias("receiver"),
    F.trim(F.col("Duration")).alias("duration_raw"),
    F.upper(F.trim(F.col("CallType"))).alias("call_type"),
    F.trim(F.col("TowerID")).alias("tower_id"),
    F.trim(F.col("Timestamp")).alias("timestamp_raw"),
)

cdr = (
    cdr
    .withColumn("duration_numeric", F.col("duration_raw").cast("double"))
    .withColumn("call_timestamp", parse_timestamp("timestamp_raw"))
    .withColumn(
        "duration_seconds",
        F.when(
            F.col("duration_raw").isNull() | (F.col("duration_raw") == ""),
            F.lit(0.0),
        ).otherwise(F.col("duration_numeric")),
    )
)

# Deterministic duplicate handling: retain the latest parsed timestamp.
dedup_window = Window.partitionBy("call_id").orderBy(
    F.col("call_timestamp").desc_nulls_last(),
    F.col("caller").asc_nulls_last(),
    F.col("receiver").asc_nulls_last(),
)
cdr = (
    cdr
    .withColumn("_dedup_rank", F.row_number().over(dedup_window))
    .filter(F.col("_dedup_rank") == 1)
    .drop("_dedup_rank")
)


# =============================================================================
# 5. ENRICH: JOIN CDR WITH CUSTOMER MASTER AND TOWER MASTER
# =============================================================================
enriched = (
    cdr.alias("c")
    .join(
        customer.alias("m"),
        F.col("c.caller") == F.col("m.customer_phone"),
        "left",
    )
    .join(
        tower.alias("t"),
        F.col("c.tower_id") == F.col("t.tower_id"),
        "left",
    )
    .select(
        F.col("c.call_id"),
        F.col("c.caller"),
        F.col("c.receiver"),
        F.col("c.duration_raw"),
        F.col("c.duration_numeric"),
        F.col("c.duration_seconds"),
        F.col("c.call_type"),
        F.col("c.tower_id"),
        F.col("c.timestamp_raw"),
        F.col("c.call_timestamp"),
        F.col("m.customer_name"),
        F.col("m.plan_type"),
        F.col("m.customer_phone"),
        F.col("t.tower_region"),
        F.col("t.tower_city"),
        F.col("t.tower_id").alias("matched_tower_id"),
    )
)


# =============================================================================
# 6. VALIDATION: CAPTURE REJECTION REASONS
# =============================================================================
checks = [
    (
        F.col("call_id").isNull() | (F.col("call_id") == ""),
        "MISSING_CALL_ID",
    ),
    (
        F.col("caller").isNull() | (~F.col("caller").rlike(PHONE_REGEX)),
        "INVALID_CALLER_PHONE",
    ),
    (
        F.col("receiver").isNull() | (~F.col("receiver").rlike(PHONE_REGEX)),
        "INVALID_RECEIVER_PHONE",
    ),
    (
        F.col("duration_raw").isNotNull()
        & (F.col("duration_raw") != "")
        & F.col("duration_numeric").isNull(),
        "NON_NUMERIC_DURATION",
    ),
    (
        F.col("duration_seconds").isNull(),
        "MISSING_OR_INVALID_DURATION",
    ),
    (
        F.col("duration_seconds") < 0,
        "NEGATIVE_DURATION",
    ),
    (
        F.col("call_timestamp").isNull(),
        "INVALID_TIMESTAMP",
    ),
    (
        F.col("customer_phone").isNull(),
        "CUSTOMER_NOT_FOUND",
    ),
    (
        F.col("matched_tower_id").isNull(),
        "TOWER_NOT_FOUND",
    ),
]

reason_expressions = [
    F.when(condition, F.lit(reason))
    for condition, reason in checks
]

enriched = enriched.withColumn(
    "rejection_reasons",
    F.concat_ws(",", *reason_expressions),
)

valid = enriched.filter(F.col("rejection_reasons") == "")
rejected = enriched.filter(F.col("rejection_reasons") != "")


# =============================================================================
# 7. BUSINESS TRANSFORMATIONS FOR VALID RECORDS
# =============================================================================
valid = (
    valid
    .withColumn("duration_seconds", F.col("duration_seconds").cast("long"))
    .withColumn(
        "revenue",
        F.round(
            F.col("duration_seconds") * F.lit(REVENUE_PER_SEC),
            2,
        ),
    )
    .withColumn(
        "is_international",
        F.when(F.col("call_type") == "INT", F.lit(1))
         .otherwise(F.lit(0)),
    )
    .withColumn("call_date", F.to_date("call_timestamp"))
    .withColumn("processing_timestamp", F.current_timestamp())
    .select(
        "call_id",
        "caller",
        "receiver",
        "duration_seconds",
        "call_type",
        "tower_id",
        "call_timestamp",
        "call_date",
        "revenue",
        "is_international",
        "customer_name",
        "plan_type",
        "tower_region",
        "tower_city",
        "processing_timestamp",
    )
)

rejected = rejected.withColumn(
    "processing_timestamp",
    F.current_timestamp(),
)


# =============================================================================
# 8. LOAD: WRITE SILVER VALID DATA AND REJECTED DATA AS PARQUET
# =============================================================================
# Append mode is convenient for separate daily batches, but rerunning the same
# batch can create duplicates. Use unique batch paths or idempotent processing
# before using this job for repeated production runs.

print(f"Writing valid records to: {SILVER_TARGET}")
(
    valid.write
    .mode("append")
    .format("parquet")
    .partitionBy("call_date")
    .save(SILVER_TARGET)
)

print(f"Writing rejected records to: {REJECTED_TARGET}")
(
    rejected.write
    .mode("append")
    .format("parquet")
    .save(REJECTED_TARGET)
)


# =============================================================================
# 9. OPERATIONAL SUMMARY
# =============================================================================
valid_count = valid.count()
rejected_count = rejected.count()

print("========== TELECOM CDR ETL SUMMARY ==========")
print(f"Valid records: {valid_count}")
print(f"Rejected records: {rejected_count}")
print(f"Valid output: {SILVER_TARGET}")
print(f"Rejected output: {REJECTED_TARGET}")
print(f"Revenue per second: {REVENUE_PER_SEC}")
print("=============================================")

job.commit()
