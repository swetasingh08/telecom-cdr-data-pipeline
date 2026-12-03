
import duckdb
import os

# ============================================================
# 1. CONFIGURATION
# ============================================================

BUCKET = "etail-team-project-komal-2026"
AWS_REGION = "ap-southeast-1"  # Change to your actual S3 bucket region

SILVER_PATH = (
    f"s3://{BUCKET}/silver/cdr_cleaned/**/*.parquet"
)

GOLD_PATH = f"s3://{BUCKET}/Gold"

# Local DuckDB database
con = duckdb.connect("telecom_warehouse.duckdb")

print("Starting Telecom Data Warehouse ETL...")


# ============================================================
# 2. CONNECT DUCKDB TO AWS S3
# ============================================================

con.execute("INSTALL httpfs")
con.execute("LOAD httpfs")

# Uses AWS credential chain.
# Credentials can come from environment variables,
# AWS CLI profile, or supported AWS credential providers.

con.execute(f"""
    CREATE OR REPLACE SECRET s3_credentials (
        TYPE S3,
        PROVIDER CREDENTIAL_CHAIN,
        REGION '{AWS_REGION}'
    )
""")

print("S3 connection configured.")


# ============================================================
# 3. READ SILVER DATA FROM S3
# ============================================================

print("Reading Silver data from S3...")

con.execute(f"""
    CREATE OR REPLACE TABLE silver_stage AS

    SELECT
        call_id,
        caller,
        receiver,
        CAST(duration_seconds AS BIGINT) AS duration_seconds,
        call_type,
        tower_id,
        TRY_CAST(call_timestamp AS TIMESTAMP) AS call_timestamp,
        CAST(revenue AS DECIMAL(12,2)) AS revenue,
        CAST(is_international AS SMALLINT) AS is_international,
        customer_name,
        plan_type,
        tower_region,
        tower_city,
        TRY_CAST(processing_timestamp AS TIMESTAMP)
            AS processing_timestamp,

        COALESCE(
            TRY_CAST(call_date AS DATE),
            TRY_CAST(call_timestamp AS TIMESTAMP)::DATE
        ) AS call_date

    FROM read_parquet(
        '{SILVER_PATH}',
        hive_partitioning = true,
        union_by_name = true
    )
""")

silver_count = con.execute("""
    SELECT COUNT(*) FROM silver_stage
""").fetchone()[0]

print(f"Silver records loaded: {silver_count}")


# ============================================================
# 4. CREATE WAREHOUSE SCHEMA
# ============================================================

con.execute("""
    CREATE SCHEMA IF NOT EXISTS telecom_dw
""")


# ============================================================
# 5. CREATE DIMENSION TABLES
# ============================================================

# ------------------------------------------------------------
# A. CUSTOMER DIMENSION
# ------------------------------------------------------------

print("Creating DIM_CUSTOMER...")

con.execute("""
    CREATE OR REPLACE TABLE telecom_dw.dim_customer AS

    SELECT
        ROW_NUMBER() OVER (
            ORDER BY caller
        ) AS customer_key,

        caller AS phone_number,
        customer_name,
        plan_type

    FROM (
        SELECT
            caller,
            customer_name,
            plan_type,

            ROW_NUMBER() OVER (
                PARTITION BY caller
                ORDER BY customer_name, plan_type
            ) AS rn

        FROM silver_stage
        WHERE caller IS NOT NULL
    ) customers

    WHERE rn = 1
""")


# ------------------------------------------------------------
# B. TOWER DIMENSION
# ------------------------------------------------------------

print("Creating DIM_TOWER...")

con.execute("""
    CREATE OR REPLACE TABLE telecom_dw.dim_tower AS

    SELECT
        ROW_NUMBER() OVER (
            ORDER BY tower_id
        ) AS tower_key,

        tower_id,
        tower_region,
        tower_city

    FROM (
        SELECT
            tower_id,
            tower_region,
            tower_city,

            ROW_NUMBER() OVER (
                PARTITION BY tower_id
                ORDER BY tower_region, tower_city
            ) AS rn

        FROM silver_stage
        WHERE tower_id IS NOT NULL
    ) towers

    WHERE rn = 1
""")


# ------------------------------------------------------------
# C. DATE DIMENSION
# ------------------------------------------------------------

print("Creating DIM_DATE...")

con.execute("""
    CREATE OR REPLACE TABLE telecom_dw.dim_date AS

    SELECT DISTINCT

        CAST(
            STRFTIME(call_date, '%Y%m%d')
            AS INTEGER
        ) AS date_key,

        call_date AS full_date,

        EXTRACT(DAY FROM call_date)::SMALLINT AS day,

        EXTRACT(MONTH FROM call_date)::SMALLINT AS month,

        STRFTIME(call_date, '%B') AS month_name,

        EXTRACT(QUARTER FROM call_date)::SMALLINT
            AS quarter,

        EXTRACT(YEAR FROM call_date)::SMALLINT AS year,

        STRFTIME(call_date, '%A') AS day_name,

        CASE
            WHEN DAYOFWEEK(call_date) IN (0, 6)
            THEN 1
            ELSE 0
        END::SMALLINT AS weekend_flag

    FROM silver_stage
    WHERE call_date IS NOT NULL
""")


# ------------------------------------------------------------
# D. TIME DIMENSION
# ------------------------------------------------------------

print("Creating DIM_TIME...")

con.execute("""
    CREATE OR REPLACE TABLE telecom_dw.dim_time AS

    SELECT DISTINCT

        CAST(
            STRFTIME(call_timestamp, '%H%M%S')
            AS INTEGER
        ) AS time_key,

        EXTRACT(HOUR FROM call_timestamp)::SMALLINT
            AS hour,

        EXTRACT(MINUTE FROM call_timestamp)::SMALLINT
            AS minute,

        EXTRACT(SECOND FROM call_timestamp)::SMALLINT
            AS second,

        CASE
            WHEN EXTRACT(HOUR FROM call_timestamp)
                BETWEEN 5 AND 11
                THEN 'Morning'

            WHEN EXTRACT(HOUR FROM call_timestamp)
                BETWEEN 12 AND 16
                THEN 'Afternoon'

            WHEN EXTRACT(HOUR FROM call_timestamp)
                BETWEEN 17 AND 20
                THEN 'Evening'

            ELSE 'Night'
        END AS day_period

    FROM silver_stage
    WHERE call_timestamp IS NOT NULL
""")


# ------------------------------------------------------------
# E. CALL TYPE DIMENSION
# ------------------------------------------------------------

print("Creating DIM_CALL_TYPE...")

con.execute("""
    CREATE OR REPLACE TABLE telecom_dw.dim_call_type AS

    SELECT

        ROW_NUMBER() OVER (
            ORDER BY call_type
        ) AS call_type_key,

        call_type,

        CASE
            WHEN call_type = 'INT'
                THEN 'International'
            ELSE 'Other'
        END AS call_category

    FROM (
        SELECT DISTINCT call_type
        FROM silver_stage
        WHERE call_type IS NOT NULL
    ) types
""")


# ============================================================
# 6. CREATE FACT TABLE USING DIMENSION KEYS
# ============================================================

print("Creating FACT_CALLS...")

con.execute("""
    CREATE OR REPLACE TABLE telecom_dw.fact_calls AS

    SELECT

        s.call_id,

        c.customer_key,
        t.tower_key,
        d.date_key,
        tm.time_key,
        ct.call_type_key,

        s.caller,
        s.receiver,

        s.duration_seconds,
        s.revenue,
        s.is_international,

        s.call_timestamp,
        s.processing_timestamp

    FROM silver_stage s

    LEFT JOIN telecom_dw.dim_customer c
        ON s.caller = c.phone_number

    LEFT JOIN telecom_dw.dim_tower t
        ON s.tower_id = t.tower_id

    LEFT JOIN telecom_dw.dim_date d
        ON s.call_date = d.full_date

    LEFT JOIN telecom_dw.dim_time tm
        ON CAST(
            STRFTIME(s.call_timestamp, '%H%M%S')
            AS INTEGER
        ) = tm.time_key

    LEFT JOIN telecom_dw.dim_call_type ct
        ON s.call_type = ct.call_type

    WHERE
        c.customer_key IS NOT NULL
        AND t.tower_key IS NOT NULL
        AND d.date_key IS NOT NULL
        AND tm.time_key IS NOT NULL
        AND ct.call_type_key IS NOT NULL
""")


# ============================================================
# 7. EXPORT ALL SIX TABLES TO S3 GOLD LAYER
# ============================================================

print("Exporting warehouse tables to S3...")

tables = [
    "fact_calls",
    "dim_customer",
    "dim_tower",
    "dim_date",
    "dim_time",
    "dim_call_type"
]

for table in tables:

    output_path = f"{GOLD_PATH}/{table}/{table}.parquet"

    query = f"""
        COPY telecom_dw.{table}
        TO '{output_path}'
        (
            FORMAT PARQUET,
            COMPRESSION ZSTD
        )
    """

    con.execute(query)

    print(f"Uploaded: {output_path}")


# ============================================================
# 8. VALIDATION AND RECORD COUNTS
# ============================================================

print("\n========== WAREHOUSE SUMMARY ==========")

for table in tables:

    count = con.execute(
        f"SELECT COUNT(*) FROM telecom_dw.{table}"
    ).fetchone()[0]

    print(f"{table}: {count} records")


print("\nSilver input records:", silver_count)

fact_count = con.execute("""
    SELECT COUNT(*) FROM telecom_dw.fact_calls
""").fetchone()[0]

print("Fact output records:", fact_count)

print("=======================================")

con.close()

print("\nTelecom Data Warehouse ETL completed!")
