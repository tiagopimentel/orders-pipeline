"""
PySpark Processing Module
=========================
Core processing logic for the orders pipeline.

Responsibilities
----------------
1. Read staged CSV data (output of extractor.py)
2. Cast / validate column types
3. Drop records with null critical fields (order_id, amount < 0)
4. **Deduplicate** orders using a "latest-wins" Window strategy
5. Tag late-arriving records
6. Compute per-day analytical aggregations
7. Write detail (Parquet) and aggregated (Parquet) outputs

Deduplication strategy — "latest ingested_at wins"
----------------------------------------------------
The source table may contain multiple events for the same order_id due to:
  - Retries from the origin system (same business event, new event_id)
  - Status updates (order moves from pending → paid)
  - Operational inconsistencies / double inserts

We resolve this with a PySpark Window function:

    window_spec = Window.partitionBy("order_id").orderBy(col("ingested_at").desc())
    df.withColumn("row_num", row_number().over(window_spec))
      .filter(col("row_num") == 1)

Trade-off: We keep the *most recent snapshot* per order.
Historical state changes (e.g. pending → paid transitions) are NOT preserved.
For full history, an SCD Type 2 or event-sourcing pattern would be required,
but that is beyond the scope of this challenge.

Late-arrival definition
-----------------------
A record is considered a late arrival when:
    ingested_at > business_date + 1 day

These are tagged with `is_late_arrival = True` for downstream monitoring.

SparkSession configuration (local mode)
----------------------------------------
- master("local[*]")  — uses all available cores
- spark.sql.shuffle.partitions = 4  — avoids 200-partition overhead locally
- spark.sql.adaptive.enabled = true — AQE enabled for plan optimisation
"""

import logging
from pathlib import Path
from typing import Dict, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.window import Window

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# SparkSession factory
# ---------------------------------------------------------------------------


def create_spark_session(app_name: str | None = None) -> SparkSession:
    """
    Create and configure a SparkSession for local execution.

    In production the master would be replaced with a cluster URL or
    submitted via spark-submit; the rest of the config would be managed
    by the cluster's spark-defaults.conf.
    """
    from config.settings import Settings  # noqa: PLC0415

    name = app_name or Settings.SPARK_APP_NAME

    spark = (
        SparkSession.builder.appName(name)
        .master(Settings.SPARK_MASTER)
        .config("spark.driver.memory", Settings.SPARK_DRIVER_MEMORY)
        # Reduce shuffle partitions for local/small datasets
        .config(
            "spark.sql.shuffle.partitions",
            str(Settings.SPARK_SHUFFLE_PARTITIONS),
        )
        # Adaptive Query Execution — dynamically coalesces partitions
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        # Reduce verbosity
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    logger.info("SparkSession created | master=%s | app=%s", Settings.SPARK_MASTER, name)
    return spark


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------


def get_raw_schema() -> StructType:
    """
    Expected schema for the CSV produced by the extractor.

    Using explicit types rather than inferSchema avoids incorrect type
    inference on timestamps and prevents full-dataset scans for type probing.
    """
    return StructType(
        [
            StructField("event_id", IntegerType(), nullable=True),
            StructField("order_id", IntegerType(), nullable=True),
            StructField("customer_id", IntegerType(), nullable=True),
            StructField("status", StringType(), nullable=True),
            StructField("amount", DoubleType(), nullable=True),
            StructField("business_date", StringType(), nullable=True),
            StructField("ingested_at", StringType(), nullable=True),
            StructField("source_file", StringType(), nullable=True),
        ]
    )


# ---------------------------------------------------------------------------
# Transformation steps
# ---------------------------------------------------------------------------


def cast_and_validate(df: DataFrame) -> DataFrame:
    """
    Step 1 — Type casting and basic data quality.

    - Cast ingested_at to TimestampType
    - Cast business_date to DateType
    - Drop rows where order_id is null (cannot deduplicate without key)
    - Drop rows where amount < 0 (negative amounts are invalid)
    - Normalise status to lowercase for consistent grouping
    """
    df = (
        df.withColumn("ingested_at", F.to_timestamp("ingested_at"))
        .withColumn("business_date", F.to_date("business_date"))
        .withColumn("amount", F.col("amount").cast(DoubleType()))
        .withColumn("status", F.lower(F.trim(F.col("status"))))
        .filter(F.col("order_id").isNotNull())
        .filter(F.col("amount").isNotNull())
        .filter(F.col("amount") >= 0)
    )
    return df


def deduplicate_orders(df: DataFrame) -> Tuple[DataFrame, Dict]:
    """
    Step 2 — Deduplication via Window ROW_NUMBER.

    Partition by order_id, order by ingested_at DESC so the most recently
    ingested record for each order is ranked #1.  We keep only rank == 1.

    This handles:
    - Exact duplicates (same event_id, same payload resubmitted)
    - Status updates (newer event has updated status / amount)

    Returns
    -------
    (deduplicated_df, stats_dict)
    """
    window_spec = Window.partitionBy("order_id").orderBy(
        F.col("ingested_at").desc()
    )

    df_ranked = df.withColumn("_row_num", F.row_number().over(window_spec))
    df_dedup = df_ranked.filter(F.col("_row_num") == 1).drop("_row_num")

    original_count = df.count()
    dedup_count = df_dedup.count()
    removed = original_count - dedup_count

    stats = {
        "original_count": original_count,
        "dedup_count": dedup_count,
        "duplicates_removed": removed,
    }

    logger.info(
        "Deduplication | original=%d → deduplicated=%d | removed=%d duplicates",
        original_count,
        dedup_count,
        removed,
    )
    return df_dedup, stats


def tag_late_arrivals(df: DataFrame, business_date: str) -> DataFrame:
    """
    Step 3 — Tag records where ingested_at > business_date + 1 day.

    These records arrived late relative to their business_date and may
    have been missed in earlier pipeline runs.  Tagging allows downstream
    consumers to distinguish on-time vs late data and drives alerting.
    """
    cutoff = F.date_add(F.to_date(F.lit(business_date)), 1)
    df = df.withColumn(
        "is_late_arrival",
        F.when(F.to_date(F.col("ingested_at")) > cutoff, F.lit(True)).otherwise(
            F.lit(False)
        ),
    )
    return df


def compute_aggregations(
    df: DataFrame,
    business_date: str,
    execution_date: str,
) -> DataFrame:
    """
    Step 4 — Per-business-date analytical aggregations.

    Produces one row per business_date with order KPIs:
    - total_orders, total_revenue, unique_customers
    - paid / pending / cancelled order counts
    - late_arrival_count
    - avg / max / min order value
    - pipeline metadata (processed_at, pipeline_execution_date)
    """
    agg_df = df.groupBy("business_date").agg(
        F.count("order_id").alias("total_orders"),
        F.round(F.sum("amount"), 2).alias("total_revenue"),
        F.countDistinct("customer_id").alias("unique_customers"),
        F.sum(F.when(F.col("status") == "paid", 1).otherwise(0)).alias("paid_orders"),
        F.sum(F.when(F.col("status") == "pending", 1).otherwise(0)).alias(
            "pending_orders"
        ),
        F.sum(F.when(F.col("status") == "cancelled", 1).otherwise(0)).alias(
            "cancelled_orders"
        ),
        F.sum(
            F.when(F.col("is_late_arrival") == True, 1).otherwise(0)  # noqa: E712
        ).alias("late_arrival_count"),
        F.round(F.avg("amount"), 2).alias("avg_order_value"),
        F.round(F.max("amount"), 2).alias("max_order_value"),
        F.round(F.min("amount"), 2).alias("min_order_value"),
    )

    agg_df = agg_df.withColumn(
        "processed_at", F.lit(execution_date)
    ).withColumn(
        "pipeline_execution_date", F.lit(execution_date)
    )

    return agg_df


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def run_spark_job(
    input_path: str,
    business_date: str,
    execution_date: str,
) -> Dict:
    """
    Main PySpark processing entry point called by the Airflow task.

    Parameters
    ----------
    input_path : str
        Path to the staging CSV file written by extract_window.
    business_date : str
        ISO date string (YYYY-MM-DD) for the business day being processed.
    execution_date : str
        ISO date string of the Airflow execution/logical date.

    Returns
    -------
    dict
        Processing metrics and output paths for XCom.
    """
    from config.settings import Settings  # noqa: PLC0415

    spark = create_spark_session()

    try:
        # ------------------------------------------------------------------
        # 1. Read staging CSV
        # ------------------------------------------------------------------
        logger.info("Reading staging file | path=%s", input_path)
        df = spark.read.csv(
            input_path,
            header=True,
            schema=get_raw_schema(),
        )

        raw_count = df.count()
        logger.info("Rows read from staging: %d", raw_count)

        if raw_count == 0:
            logger.warning("No data for business_date=%s — skipping", business_date)
            return {
                "output_path": None,
                "processed_rows": 0,
                "deduplicated_rows": 0,
                "late_arrivals": 0,
                "status": "empty",
            }

        # ------------------------------------------------------------------
        # 2. Cast & validate
        # ------------------------------------------------------------------
        df = cast_and_validate(df)

        # ------------------------------------------------------------------
        # 3. Deduplicate
        # ------------------------------------------------------------------
        df_dedup, dedup_stats = deduplicate_orders(df)

        # ------------------------------------------------------------------
        # 4. Tag late arrivals
        # ------------------------------------------------------------------
        df_tagged = tag_late_arrivals(df_dedup, business_date)
        late_count = df_tagged.filter(F.col("is_late_arrival") == True).count()  # noqa: E712
        logger.info("Late arrivals tagged: %d", late_count)

        # ------------------------------------------------------------------
        # 5. Persist detail (deduplicated, with is_late_arrival flag)
        # ------------------------------------------------------------------
        output_dir = Path(Settings.OUTPUT_PATH) / business_date
        output_dir.mkdir(parents=True, exist_ok=True)

        detail_path = str(output_dir / "orders_processed")
        (
            df_tagged
            .coalesce(1)          # single file for local simplicity
            .write
            .mode("overwrite")    # idempotent — safe to rerun
            .parquet(detail_path)
        )
        logger.info("Detail Parquet written | path=%s", detail_path)

        # ------------------------------------------------------------------
        # 6. Compute & persist aggregations
        # ------------------------------------------------------------------
        df_agg = compute_aggregations(df_tagged, business_date, execution_date)

        agg_path = str(output_dir / "orders_analytical")
        (
            df_agg
            .coalesce(1)
            .write
            .mode("overwrite")
            .parquet(agg_path)
        )
        logger.info("Aggregated Parquet written | path=%s", agg_path)

        # Log aggregation preview
        df_agg.show(truncate=False)

        return {
            "output_path": str(output_dir),
            "detail_path": detail_path,
            "agg_path": agg_path,
            "processed_rows": dedup_stats["dedup_count"],
            "deduplicated_rows": dedup_stats["duplicates_removed"],
            "late_arrivals": late_count,
            "status": "success",
        }

    finally:
        spark.stop()
        logger.info("SparkSession stopped")
