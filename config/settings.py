"""
Pipeline Configuration Settings
================================
Central configuration for the orders pipeline.
Environment-aware: adapts between Docker (Airflow) and local execution.
"""

import os
from pathlib import Path


class Settings:
    """
    Centralized settings for the orders pipeline.

    Path resolution strategy:
    - Inside Docker/Airflow: uses /opt/airflow as base
    - Local execution: uses project root as base
    """

    # -------------------------------------------------------------------------
    # Base directories
    # -------------------------------------------------------------------------
    BASE_DIR: Path = (
        Path("/opt/airflow")
        if os.path.exists("/opt/airflow")
        else Path(__file__).parent.parent
    )

    # -------------------------------------------------------------------------
    # Source (raw) database
    # -------------------------------------------------------------------------
    SOURCE_DB_PATH: str = str(BASE_DIR / "data" / "orders.db")
    SOURCE_TABLE: str = "orders_raw"

    # -------------------------------------------------------------------------
    # Analytical output database
    # -------------------------------------------------------------------------
    ANALYTICAL_DB_PATH: str = str(BASE_DIR / "output" / "analytics.db")
    ANALYTICAL_TABLE: str = "orders_analytical"

    # -------------------------------------------------------------------------
    # Intermediate staging (extracted CSVs before Spark)
    # -------------------------------------------------------------------------
    STAGING_PATH: str = str(BASE_DIR / "output" / "staging")

    # -------------------------------------------------------------------------
    # Processed output (Parquet files)
    # -------------------------------------------------------------------------
    OUTPUT_PATH: str = str(BASE_DIR / "output" / "processed")

    # -------------------------------------------------------------------------
    # Metrics / observability
    # -------------------------------------------------------------------------
    METRICS_PATH: str = str(BASE_DIR / "output" / "metrics")
    METRICS_FILE: str = "pipeline_metrics.jsonl"

    # -------------------------------------------------------------------------
    # Pipeline behaviour
    # -------------------------------------------------------------------------
    # Number of past days included when scanning for late-arriving records
    LOOKBACK_DAYS: int = int(os.getenv("PIPELINE_LOOKBACK_DAYS", "7"))

    # -------------------------------------------------------------------------
    # Spark settings
    # -------------------------------------------------------------------------
    SPARK_APP_NAME: str = "OrdersPipeline"
    SPARK_MASTER: str = os.getenv("SPARK_MASTER", "local[*]")
    SPARK_DRIVER_MEMORY: str = os.getenv("SPARK_DRIVER_MEMORY", "2g")
    # Reduced shuffle partitions for local mode; increase for cluster
    SPARK_SHUFFLE_PARTITIONS: int = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
