"""
Silver ETL Tests
Bronze -> Silver

Validates:
- Python syntax
- Bronze source paths
- Required source columns
- Data cleaning
- CallID deduplication
- Customer and Tower joins
- Data quality checks
- Revenue calculation
- Silver and rejected records output
- Glue job commit

These tests do not execute AWS Glue.
"""

import ast
import unittest
from pathlib import Path


# ============================================================
# CONFIGURATION
# ============================================================

ROOT_DIR = Path(__file__).resolve().parent.parent

ETL_FILE = ROOT_DIR / "script" / "telecom-etl.py"


def load_etl_script():

    if not ETL_FILE.exists():
        raise FileNotFoundError(
            f"Glue ETL script not found: {ETL_FILE}"
        )

    code = ETL_FILE.read_text(encoding="utf-8")

    # Validate Python syntax without executing Glue code.
    ast.parse(code, filename=str(ETL_FILE))

    return code


# ============================================================
# SILVER ETL TEST CASES
# ============================================================

class TestSilverETL(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.code = load_etl_script()

    # --------------------------------------------------------
    # TEST 1: Python syntax
    # --------------------------------------------------------

    def test_01_python_syntax(self):

        ast.parse(self.code)

    # --------------------------------------------------------
    # TEST 2: Bronze source paths
    # --------------------------------------------------------

    def test_02_bronze_source_paths(self):

        paths = [
            "Bronze/cdr_raw/",
            "Bronze/customer_master_raw/",
            "Bronze/tower_master_raw/"
        ]

        for path in paths:

            with self.subTest(path=path):
                self.assertIn(path, self.code)

    # --------------------------------------------------------
    # TEST 3: Required CDR columns
    # --------------------------------------------------------

    def test_03_cdr_columns(self):

        columns = [
            "CallID",
            "Caller",
            "Receiver",
            "Duration",
            "CallType",
            "TowerID",
            "Timestamp"
        ]

        for column in columns:

            with self.subTest(column=column):
                self.assertIn(f'"{column}"', self.code)

    # --------------------------------------------------------
    # TEST 4: Master dataset columns
    # --------------------------------------------------------

    def test_04_master_columns(self):

        columns = [
            "PhoneNumber",
            "CustomerName",
            "PlanType",
            "Region",
            "City"
        ]

        for column in columns:

            with self.subTest(column=column):
                self.assertIn(f'"{column}"', self.code)

    # --------------------------------------------------------
    # TEST 5: Phone number cleaning
    # --------------------------------------------------------

    def test_05_phone_cleaning(self):

        self.assertIn("regexp_replace", self.code)

        self.assertIn("PHONE_REGEX", self.code)

    # --------------------------------------------------------
    # TEST 6: CallID deduplication
    # --------------------------------------------------------

    def test_06_call_deduplication(self):

        self.assertIn("partitionBy", self.code)

        self.assertIn("row_number", self.code.lower())

        self.assertIn("_dedup_rank", self.code)

    # --------------------------------------------------------
    # TEST 7: Customer and Tower joins
    # --------------------------------------------------------

    def test_07_master_data_joins(self):

        self.assertIn("customer_phone", self.code)

        self.assertIn("matched_tower_id", self.code)

        self.assertIn('"left"', self.code)

    # --------------------------------------------------------
    # TEST 8: Data quality validation
    # --------------------------------------------------------

    def test_08_rejection_reasons(self):

        reasons = [
            "MISSING_CALL_ID",
            "INVALID_CALLER_PHONE",
            "INVALID_RECEIVER_PHONE",
            "NON_NUMERIC_DURATION",
            "MISSING_OR_INVALID_DURATION",
            "NEGATIVE_DURATION",
            "INVALID_TIMESTAMP",
            "CUSTOMER_NOT_FOUND",
            "TOWER_NOT_FOUND"
        ]

        for reason in reasons:

            with self.subTest(reason=reason):
                self.assertIn(reason, self.code)

    # --------------------------------------------------------
    # TEST 9: Valid and rejected records
    # --------------------------------------------------------

    def test_09_valid_rejected_split(self):

        self.assertIn(
            'enriched.filter(F.col("rejection_reasons") == "")',
            self.code
        )

        self.assertIn(
            'enriched.filter(F.col("rejection_reasons") != "")',
            self.code
        )

    # --------------------------------------------------------
    # TEST 10: Revenue calculation
    # --------------------------------------------------------

    def test_10_revenue_calculation(self):

        self.assertIn(
            "REVENUE_PER_SEC = 0.02",
            self.code
        )

        self.assertIn('"revenue"', self.code)

    # --------------------------------------------------------
    # TEST 11: International call flag
    # --------------------------------------------------------

    def test_11_international_call_flag(self):

        self.assertIn('"is_international"', self.code)

        self.assertIn(
            'F.col("call_type") == "INT"',
            self.code
        )

    # --------------------------------------------------------
    # TEST 12: Silver output
    # --------------------------------------------------------

    def test_12_silver_output(self):

        self.assertIn(
            "silver/cdr_cleaned/",
            self.code
        )

        self.assertIn(
            '.mode("append")',
            self.code
        )

        self.assertIn(
            '.format("parquet")',
            self.code
        )

    # --------------------------------------------------------
    # TEST 13: Rejected records output
    # --------------------------------------------------------

    def test_13_rejected_output(self):

        self.assertIn(
            "silver/rejected_records/",
            self.code
        )

    # --------------------------------------------------------
    # TEST 14: Processing timestamp
    # --------------------------------------------------------

    def test_14_processing_timestamp(self):

        self.assertIn(
            "processing_timestamp",
            self.code
        )

        self.assertIn(
            "current_timestamp",
            self.code
        )

    # --------------------------------------------------------
    # TEST 15: Glue job commit
    # --------------------------------------------------------

    def test_15_glue_job_commit(self):

        self.assertIn(
            "job.commit()",
            self.code
        )


# ============================================================
# EXECUTION
# ============================================================

if __name__ == "__main__":

    print("\n========== SILVER ETL TESTS ==========\n")

    result = unittest.main(verbosity=2, exit=False)

    if not result.result.wasSuccessful():
        raise SystemExit(1)
