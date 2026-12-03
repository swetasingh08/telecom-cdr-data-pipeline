"""
Gold Warehouse ETL Tests
Silver -> Gold

Validates:
- Python syntax
- DuckDB connection
- S3 configuration
- Silver Parquet input
- Warehouse schema
- Five dimension tables
- Fact table
- Dimension keys
- Fact table joins
- Gold Parquet exports
- Record counts
- Database connection closure

These tests do not connect to AWS or execute DuckDB.
"""

import ast
import unittest
from pathlib import Path


# ============================================================
# CONFIGURATION
# ============================================================

ROOT_DIR = Path(__file__).resolve().parent.parent

WAREHOUSE_FILE = (
    ROOT_DIR / "script" / "telecom-warehouse.py"
)


def load_warehouse_script():

    if not WAREHOUSE_FILE.exists():
        raise FileNotFoundError(
            f"Warehouse script not found: {WAREHOUSE_FILE}"
        )

    code = WAREHOUSE_FILE.read_text(encoding="utf-8")

    # Validate Python syntax without executing the script.
    ast.parse(code, filename=str(WAREHOUSE_FILE))

    return code


# ============================================================
# GOLD WAREHOUSE TEST CASES
# ============================================================

class TestGoldETL(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        cls.code = load_warehouse_script()
        cls.lower_code = cls.code.lower()

    # --------------------------------------------------------
    # TEST 1: Python syntax
    # --------------------------------------------------------

    def test_01_python_syntax(self):

        ast.parse(self.code)

    # --------------------------------------------------------
    # TEST 2: DuckDB import
    # --------------------------------------------------------

    def test_02_duckdb_import(self):

        self.assertIn(
            "import duckdb",
            self.lower_code
        )

    # --------------------------------------------------------
    # TEST 3: S3 HTTPFS configuration
    # --------------------------------------------------------

    def test_03_s3_httpfs(self):

        self.assertIn("install httpfs", self.lower_code)

        self.assertIn("load httpfs", self.lower_code)

    # --------------------------------------------------------
    # TEST 4: AWS credential configuration
    # --------------------------------------------------------

    def test_04_aws_credentials(self):

        self.assertIn(
            "credential_chain",
            self.lower_code
        )

        self.assertIn(
            "region",
            self.lower_code
        )

    # --------------------------------------------------------
    # TEST 5: Silver S3 input
    # --------------------------------------------------------

    def test_05_silver_input(self):

        self.assertIn(
            "silver/cdr_cleaned/",
            self.code
        )

        self.assertIn(
            "read_parquet",
            self.lower_code
        )

    # --------------------------------------------------------
    # TEST 6: Silver partition handling
    # --------------------------------------------------------

    def test_06_partition_handling(self):

        self.assertIn(
            "hive_partitioning",
            self.lower_code
        )

        self.assertIn(
            "union_by_name",
            self.lower_code
        )

    # --------------------------------------------------------
    # TEST 7: Warehouse schema
    # --------------------------------------------------------

    def test_07_warehouse_schema(self):

        self.assertIn(
            "telecom_dw",
            self.code
        )

    # --------------------------------------------------------
    # TEST 8: Dimension tables
    # --------------------------------------------------------

    def test_08_dimension_tables(self):

        dimensions = [
            "dim_customer",
            "dim_tower",
            "dim_date",
            "dim_time",
            "dim_call_type"
        ]

        for table in dimensions:

            with self.subTest(table=table):
                self.assertIn(table, self.code)

    # --------------------------------------------------------
    # TEST 9: Fact table
    # --------------------------------------------------------

    def test_09_fact_table(self):

        self.assertIn(
            "fact_calls",
            self.code
        )

    # --------------------------------------------------------
    # TEST 10: Dimension key generation
    # --------------------------------------------------------

    def test_10_dimension_keys(self):

        keys = [
            "customer_key",
            "tower_key",
            "date_key",
            "time_key",
            "call_type_key"
        ]

        for key in keys:

            with self.subTest(key=key):
                self.assertIn(key, self.code)

    # --------------------------------------------------------
    # TEST 11: Surrogate key generation
    # --------------------------------------------------------

    def test_11_surrogate_keys(self):

        self.assertIn(
            "ROW_NUMBER()",
            self.code
        )

    # --------------------------------------------------------
    # TEST 12: Fact table dimension joins
    # --------------------------------------------------------

    def test_12_fact_dimension_joins(self):

        self.assertIn(
            "LEFT JOIN",
            self.code
        )

        self.assertIn(
            "dim_customer",
            self.code
        )

        self.assertIn(
            "dim_tower",
            self.code
        )

        self.assertIn(
            "dim_date",
            self.code
        )

        self.assertIn(
            "dim_time",
            self.code
        )

        self.assertIn(
            "dim_call_type",
            self.code
        )

    # --------------------------------------------------------
    # TEST 13: Gold S3 output
    # --------------------------------------------------------

    def test_13_gold_output(self):

        self.assertIn(
            "Gold",
            self.code
        )

    # --------------------------------------------------------
    # TEST 14: Six warehouse tables exported
    # --------------------------------------------------------

    def test_14_gold_table_exports(self):

        tables = [
            "fact_calls",
            "dim_customer",
            "dim_tower",
            "dim_date",
            "dim_time",
            "dim_call_type"
        ]

        for table in tables:

            with self.subTest(table=table):
                self.assertIn(table, self.code)

    # --------------------------------------------------------
    # TEST 15: Parquet format
    # --------------------------------------------------------

    def test_15_parquet_format(self):

        self.assertIn(
            "FORMAT PARQUET",
            self.code
        )

    # --------------------------------------------------------
    # TEST 16: Compression
    # --------------------------------------------------------

    def test_16_parquet_compression(self):

        self.assertIn(
            "COMPRESSION ZSTD",
            self.code
        )

    # --------------------------------------------------------
    # TEST 17: Record count validation
    # --------------------------------------------------------

    def test_17_record_counts(self):

        self.assertIn(
            "COUNT(*)",
            self.code
        )

    # --------------------------------------------------------
    # TEST 18: Database closure
    # --------------------------------------------------------

    def test_18_database_connection_closed(self):

        self.assertIn(
            "con.close()",
            self.code
        )


# ============================================================
# EXECUTION
# ============================================================

if __name__ == "__main__":

    print("\n========== GOLD ETL TESTS ==========\n")

    result = unittest.main(verbosity=2, exit=False)

    if not result.result.wasSuccessful():
        raise SystemExit(1)
