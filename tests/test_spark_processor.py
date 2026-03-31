"""
Unit tests — PySpark Processor module
========================================
Uses a single SparkSession shared across the session (session-scoped fixture)
to avoid the overhead of starting/stopping Spark for each test.

Tests cover:
  - cast_and_validate: type casting and null filtering
  - deduplicate_orders: latest-wins strategy
  - tag_late_arrivals: correct late-arrival tagging
  - compute_aggregations: KPI calculations
"""

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


# ---------------------------------------------------------------------------
# Session-scoped SparkSession fixture
# (shared across all tests in this module for performance)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="session")
def spark():
    """Create a minimal SparkSession for testing."""
    from unittest.mock import patch

    # Override Spark config for tests (minimal resources)
    with patch("config.settings.Settings.SPARK_SHUFFLE_PARTITIONS", 2):
        from src.process.spark_processor import create_spark_session

        session = create_spark_session("test_orders_processor")
        yield session
        session.stop()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def make_orders_df(spark, rows, schema=None):
    """Create a DataFrame from a list of tuples with the standard schema."""
    if schema is None:
        schema = StructType([
            StructField("event_id",     IntegerType(), True),
            StructField("order_id",     IntegerType(), True),
            StructField("customer_id",  IntegerType(), True),
            StructField("status",       StringType(),  True),
            StructField("amount",       DoubleType(),  True),
            StructField("business_date", StringType(), True),
            StructField("ingested_at",  StringType(),  True),
            StructField("source_file",  StringType(),  True),
        ])
    df = spark.createDataFrame(rows, schema)
    return df.withColumn("ingested_at", F.to_timestamp("ingested_at"))


# ---------------------------------------------------------------------------
# cast_and_validate
# ---------------------------------------------------------------------------


class TestCastAndValidate:
    def test_drops_null_order_id(self, spark):
        from src.process.spark_processor import cast_and_validate

        rows = [
            (1, 1001, 501, "paid",  100.0, "2026-03-15", "2026-03-15 08:00:00", "b1"),
            (2, None, 502, "paid",   80.0, "2026-03-15", "2026-03-15 08:01:00", "b1"),
        ]
        df = make_orders_df(spark, rows)
        result = cast_and_validate(df)
        assert result.count() == 1

    def test_drops_negative_amount(self, spark):
        from src.process.spark_processor import cast_and_validate

        rows = [
            (1, 1001, 501, "paid",   100.0, "2026-03-15", "2026-03-15 08:00:00", "b1"),
            (2, 1002, 502, "refund", -50.0, "2026-03-15", "2026-03-15 08:01:00", "b1"),
        ]
        df = make_orders_df(spark, rows)
        result = cast_and_validate(df)
        assert result.count() == 1

    def test_normalises_status_to_lowercase(self, spark):
        from src.process.spark_processor import cast_and_validate

        rows = [
            (1, 1001, 501, "PAID",   100.0, "2026-03-15", "2026-03-15 08:00:00", "b1"),
            (2, 1002, 502, "Pending", 80.0, "2026-03-15", "2026-03-15 08:01:00", "b1"),
        ]
        df = make_orders_df(spark, rows)
        result = cast_and_validate(df)
        statuses = {r["status"] for r in result.collect()}
        assert statuses == {"paid", "pending"}


# ---------------------------------------------------------------------------
# deduplicate_orders
# ---------------------------------------------------------------------------


class TestDeduplicateOrders:
    def test_keeps_latest_ingested_record(self, spark):
        """For order 1001 with two events, the newer one should survive."""
        from src.process.spark_processor import deduplicate_orders

        rows = [
            (1, 1001, 501, "paid",  120.0, "2026-03-15", "2026-03-15 08:00:00", "b1"),
            (3, 1001, 501, "paid",  120.0, "2026-03-15", "2026-03-15 08:05:00", "b1_retry"),
        ]
        df = make_orders_df(spark, rows)
        result, stats = deduplicate_orders(df)

        assert result.count() == 1
        assert stats["duplicates_removed"] == 1
        surviving = result.collect()[0]
        assert surviving["event_id"] == 3   # newer event

    def test_keeps_status_update(self, spark):
        """An order that changes from pending to paid should end up as paid."""
        from src.process.spark_processor import deduplicate_orders

        rows = [
            (4, 1003, 503, "pending", 200.0, "2026-03-15", "2026-03-15 08:10:00", "b1"),
            (6, 1003, 503, "paid",    200.0, "2026-03-15", "2026-03-16 09:05:00", "b_update"),
        ]
        df = make_orders_df(spark, rows)
        result, stats = deduplicate_orders(df)

        assert result.count() == 1
        row = result.collect()[0]
        assert row["status"] == "paid"
        assert stats["duplicates_removed"] == 1

    def test_no_duplicates_unchanged(self, spark):
        """When all order_ids are unique, nothing should be removed."""
        from src.process.spark_processor import deduplicate_orders

        rows = [
            (1, 1001, 501, "paid", 100.0, "2026-03-15", "2026-03-15 08:00:00", "b1"),
            (2, 1002, 502, "paid",  80.0, "2026-03-15", "2026-03-15 08:01:00", "b1"),
            (3, 1003, 503, "paid", 200.0, "2026-03-15", "2026-03-15 08:02:00", "b1"),
        ]
        df = make_orders_df(spark, rows)
        result, stats = deduplicate_orders(df)

        assert result.count() == 3
        assert stats["duplicates_removed"] == 0

    def test_stats_counts_are_correct(self, spark):
        from src.process.spark_processor import deduplicate_orders

        rows = [
            (1, 1001, 501, "paid", 100.0, "2026-03-15", "2026-03-15 08:00:00", "b1"),
            (2, 1001, 501, "paid", 100.0, "2026-03-15", "2026-03-15 08:05:00", "b1"),
            (3, 1001, 501, "paid", 100.0, "2026-03-15", "2026-03-15 08:10:00", "b1"),
            (4, 1002, 502, "paid",  80.0, "2026-03-15", "2026-03-15 08:01:00", "b1"),
        ]
        df = make_orders_df(spark, rows)
        _, stats = deduplicate_orders(df)

        assert stats["original_count"] == 4
        assert stats["dedup_count"] == 2
        assert stats["duplicates_removed"] == 2


# ---------------------------------------------------------------------------
# tag_late_arrivals
# ---------------------------------------------------------------------------


class TestTagLateArrivals:
    def test_tags_late_record(self, spark):
        from src.process.spark_processor import tag_late_arrivals

        rows = [
            (1, 1001, 501, "paid", 120.0, "2026-03-15", "2026-03-17 10:00:00", "b_late"),
        ]
        df = make_orders_df(spark, rows)
        result = tag_late_arrivals(df, "2026-03-15")
        row = result.collect()[0]
        assert row["is_late_arrival"] is True

    def test_does_not_tag_ontime_record(self, spark):
        from src.process.spark_processor import tag_late_arrivals

        rows = [
            (1, 1001, 501, "paid", 120.0, "2026-03-15", "2026-03-15 08:00:00", "b1"),
        ]
        df = make_orders_df(spark, rows)
        result = tag_late_arrivals(df, "2026-03-15")
        row = result.collect()[0]
        assert row["is_late_arrival"] is False

    def test_boundary_d_plus_1_is_not_late(self, spark):
        """Ingested exactly on D+1 is NOT considered late."""
        from src.process.spark_processor import tag_late_arrivals

        rows = [
            (1, 1001, 501, "paid", 120.0, "2026-03-15", "2026-03-16 23:59:59", "b1"),
        ]
        df = make_orders_df(spark, rows)
        result = tag_late_arrivals(df, "2026-03-15")
        row = result.collect()[0]
        assert row["is_late_arrival"] is False

    def test_mixed_arrivals(self, spark):
        from src.process.spark_processor import tag_late_arrivals

        rows = [
            (1, 1001, 501, "paid", 100.0, "2026-03-15", "2026-03-15 08:00:00", "b1"),  # on time
            (2, 1002, 502, "paid",  80.0, "2026-03-15", "2026-03-16 08:00:00", "b1"),  # D+1 - ok
            (3, 1003, 503, "paid", 200.0, "2026-03-15", "2026-03-18 09:00:00", "b_l"), # late
        ]
        df = make_orders_df(spark, rows)
        result = tag_late_arrivals(df, "2026-03-15")

        late = result.filter(F.col("is_late_arrival") == True).count()   # noqa: E712
        on_time = result.filter(F.col("is_late_arrival") == False).count()  # noqa: E712
        assert late == 1
        assert on_time == 2


# ---------------------------------------------------------------------------
# compute_aggregations
# ---------------------------------------------------------------------------


class TestComputeAggregations:
    def _make_tagged_df(self, spark, rows):
        """Create a DataFrame with is_late_arrival already present."""
        schema = StructType([
            StructField("order_id",      IntegerType(), True),
            StructField("customer_id",   IntegerType(), True),
            StructField("status",        StringType(),  True),
            StructField("amount",        DoubleType(),  True),
            StructField("business_date", StringType(),  True),
            StructField("is_late_arrival", StringType(), True),
        ])
        df = spark.createDataFrame(rows, schema)
        return (
            df.withColumn("business_date", F.to_date("business_date"))
              .withColumn(
                  "is_late_arrival",
                  F.col("is_late_arrival").cast("boolean"),
              )
        )

    def test_total_orders_and_revenue(self, spark):
        from src.process.spark_processor import compute_aggregations

        rows = [
            (1001, 501, "paid",    120.0, "2026-03-15", "false"),
            (1002, 502, "paid",     80.0, "2026-03-15", "false"),
            (1003, 503, "pending", 200.0, "2026-03-15", "false"),
        ]
        df = self._make_tagged_df(spark, rows)
        result = compute_aggregations(df, "2026-03-15", "2026-03-16")
        row = result.collect()[0]

        assert row["total_orders"] == 3
        assert abs(row["total_revenue"] - 400.0) < 0.01

    def test_status_breakdowns(self, spark):
        from src.process.spark_processor import compute_aggregations

        rows = [
            (1001, 501, "paid",      120.0, "2026-03-15", "false"),
            (1002, 502, "paid",       80.0, "2026-03-15", "false"),
            (1003, 503, "pending",   200.0, "2026-03-15", "false"),
            (1004, 504, "cancelled", 150.0, "2026-03-15", "false"),
        ]
        df = self._make_tagged_df(spark, rows)
        result = compute_aggregations(df, "2026-03-15", "2026-03-16")
        row = result.collect()[0]

        assert row["paid_orders"] == 2
        assert row["pending_orders"] == 1
        assert row["cancelled_orders"] == 1

    def test_unique_customers(self, spark):
        from src.process.spark_processor import compute_aggregations

        rows = [
            (1001, 501, "paid", 100.0, "2026-03-15", "false"),
            (1002, 501, "paid", 200.0, "2026-03-15", "false"),  # same customer
            (1003, 502, "paid", 300.0, "2026-03-15", "false"),
        ]
        df = self._make_tagged_df(spark, rows)
        result = compute_aggregations(df, "2026-03-15", "2026-03-16")
        row = result.collect()[0]

        assert row["unique_customers"] == 2

    def test_late_arrival_count(self, spark):
        from src.process.spark_processor import compute_aggregations

        rows = [
            (1001, 501, "paid", 100.0, "2026-03-15", "false"),
            (1002, 502, "paid", 200.0, "2026-03-15", "true"),   # late
            (1003, 503, "paid", 300.0, "2026-03-15", "true"),   # late
        ]
        df = self._make_tagged_df(spark, rows)
        result = compute_aggregations(df, "2026-03-15", "2026-03-16")
        row = result.collect()[0]

        assert row["late_arrival_count"] == 2

    def test_pipeline_execution_date_is_set(self, spark):
        from src.process.spark_processor import compute_aggregations

        rows = [(1001, 501, "paid", 100.0, "2026-03-15", "false")]
        df = self._make_tagged_df(spark, rows)
        result = compute_aggregations(df, "2026-03-15", "2026-03-16")
        row = result.collect()[0]

        assert row["pipeline_execution_date"] == "2026-03-16"
