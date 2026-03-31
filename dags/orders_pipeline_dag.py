"""
Orders Pipeline DAG
===================
Orchestrates the processing of transactional order data.

Pipeline flow:
  start
    → validate_source        (checks SQLite source availability)
    → extract_window         (extracts temporal window to staging CSV)
    → process_with_spark     (PySpark: deduplication + aggregation)
    → persist_output         (upsert into SQLite analytical table + Parquet)
    → log_execution_metrics  (always runs, even on partial failure)
  end

Temporal strategy:
  - Processes business_date = logical_date - 1 day
  - Lookback window of 7 days to capture late-arriving records
  - catchup=True allows reprocessing past dates

Idempotency:
  - persist_output uses DELETE + INSERT for the target business_date
  - Parquet output uses mode="overwrite" for the target partition
  - Rerunning any date is safe and produces the same result

Deduplication:
  - Delegated entirely to PySpark job (see src/process/spark_processor.py)
  - Strategy: latest ingested_at wins per order_id (Window ROW_NUMBER)
"""

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Default DAG arguments
# ---------------------------------------------------------------------------
DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,          # Each run is independent
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
}


# ---------------------------------------------------------------------------
# Task callables  (imported lazily to avoid import-time failures in Airflow)
# ---------------------------------------------------------------------------

def validate_source(**context) -> dict:
    """
    Task: validate_source
    ----------------------
    Checks that the source SQLite database exists, is accessible, and
    contains the orders_raw table with at least one row.

    Raises ValueError on any check failure so Airflow marks the task as
    failed and triggers the retry policy.
    """
    import sys
    import os
    sys.path.insert(0, "/opt/airflow")

    from src.extract.extractor import validate_source_db

    execution_date = context["logical_date"].date()
    logger.info("Validating source DB | execution_date=%s", execution_date)

    result = validate_source_db()
    if not result["success"]:
        raise ValueError(f"Source validation failed: {result['message']}")

    logger.info("Source validation OK: %s", result["message"])
    return result


def extract_window(**context) -> dict:
    """
    Task: extract_window
    ---------------------
    Extracts all records for target business_date (logical_date - 1) from
    the SQLite source and writes them to a staging CSV file.

    XCom pushed:
        key="extraction_result"  →  {output_path, row_count, business_date, late_arrivals}
    """
    import sys
    sys.path.insert(0, "/opt/airflow")

    from src.extract.extractor import extract_temporal_window
    from config.settings import Settings

    execution_date = context["logical_date"].date()
    business_date = execution_date - timedelta(days=1)

    logger.info(
        "Extracting window | business_date=%s | lookback=%d days",
        business_date,
        Settings.LOOKBACK_DAYS,
    )

    result = extract_temporal_window(
        business_date=business_date,
        lookback_days=Settings.LOOKBACK_DAYS,
    )

    logger.info(
        "Extraction complete | rows=%d | late_arrivals=%d | path=%s",
        result["row_count"],
        result.get("late_arrivals", 0),
        result["output_path"],
    )

    context["ti"].xcom_push(key="extraction_result", value=result)
    return result


def process_with_spark(**context) -> dict:
    """
    Task: process_with_spark
    -------------------------
    Submits the PySpark job that:
      1. Reads the staging CSV produced by extract_window
      2. Casts/validates types and drops nulls on critical fields
      3. Deduplicates by order_id (latest ingested_at wins)
      4. Tags late-arriving records
      5. Computes analytical aggregations
      6. Writes deduplicated detail and aggregated Parquet files

    XCom pushed:
        key="processing_result"  →  {output_path, processed_rows, deduplicated_rows,
                                     late_arrivals, status}
    """
    import sys
    sys.path.insert(0, "/opt/airflow")

    from src.process.spark_processor import run_spark_job

    ti = context["ti"]
    extraction_result = ti.xcom_pull(
        key="extraction_result", task_ids="extract_window"
    )

    execution_date = context["logical_date"].date()
    business_date = execution_date - timedelta(days=1)

    logger.info("Starting Spark job | business_date=%s", business_date)

    result = run_spark_job(
        input_path=extraction_result["output_path"],
        business_date=str(business_date),
        execution_date=str(execution_date),
    )

    logger.info(
        "Spark job complete | processed=%d | dedup_removed=%d | late=%d | status=%s",
        result.get("processed_rows", 0),
        result.get("deduplicated_rows", 0),
        result.get("late_arrivals", 0),
        result.get("status"),
    )

    context["ti"].xcom_push(key="processing_result", value=result)
    return result


def persist_output(**context) -> dict:
    """
    Task: persist_output
    ---------------------
    Persists the processed Parquet output into the analytical SQLite table
    (orders_analytical) and also writes a human-readable CSV alongside the
    Parquet files.

    Idempotency: uses DELETE-then-INSERT for the target business_date so
    reruns produce the same result without duplicate rows.
    """
    import sys
    sys.path.insert(0, "/opt/airflow")

    from src.load.loader import persist_analytical_output

    ti = context["ti"]
    processing_result = ti.xcom_pull(
        key="processing_result", task_ids="process_with_spark"
    )

    execution_date = context["logical_date"].date()
    business_date = str(execution_date - timedelta(days=1))

    if processing_result.get("status") == "empty":
        logger.warning("No data to persist for business_date=%s", business_date)
        return {"status": "skipped", "rows_upserted": 0}

    result = persist_analytical_output(
        input_path=processing_result["output_path"],
        business_date=business_date,
    )

    logger.info(
        "Persist complete | rows=%d | db=%s",
        result.get("rows_upserted", 0),
        result.get("db_path"),
    )
    return result


def log_execution_metrics(**context) -> dict:
    """
    Task: log_execution_metrics
    ----------------------------
    Always executed (trigger_rule=all_done) so metrics are captured even
    when upstream tasks fail.

    Writes a JSONL entry to output/metrics/pipeline_metrics.jsonl.
    """
    import sys
    sys.path.insert(0, "/opt/airflow")

    from src.utils.metrics import log_pipeline_metrics

    ti = context["ti"]
    execution_date = context["logical_date"].date()
    business_date = str(execution_date - timedelta(days=1))

    extraction_result = ti.xcom_pull(
        key="extraction_result", task_ids="extract_window"
    ) or {}
    processing_result = ti.xcom_pull(
        key="processing_result", task_ids="process_with_spark"
    ) or {}

    metrics = {
        "dag_id": context["dag"].dag_id,
        "run_id": context["run_id"],
        "business_date": business_date,
        "execution_date": str(execution_date),
        "extracted_rows": extraction_result.get("row_count", 0),
        "late_arrivals_extracted": extraction_result.get("late_arrivals", 0),
        "processed_rows": processing_result.get("processed_rows", 0),
        "deduplicated_rows_removed": processing_result.get("deduplicated_rows", 0),
        "late_arrivals_tagged": processing_result.get("late_arrivals", 0),
        "spark_status": processing_result.get("status", "unknown"),
    }

    log_pipeline_metrics(metrics)
    logger.info("Metrics logged: %s", metrics)
    return metrics


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="orders_pipeline",
    default_args=DEFAULT_ARGS,
    description=(
        "Pipeline de processamento de pedidos com janela temporal e "
        "deduplicação — Verity Technical Challenge"
    ),
    schedule_interval="0 6 * * *",   # Daily at 06:00 UTC
    start_date=days_ago(7),
    catchup=True,                    # Enable backfill / reprocessing
    max_active_runs=1,               # Prevent concurrent runs on same DB
    tags=["orders", "pipeline", "batch", "verity"],
    doc_md=__doc__,
) as dag:

    start = EmptyOperator(task_id="start")

    validate = PythonOperator(
        task_id="validate_source",
        python_callable=validate_source,
        doc_md=(
            "Verifica que o banco SQLite de origem existe e está acessível "
            "antes de qualquer extração."
        ),
    )

    extract = PythonOperator(
        task_id="extract_window",
        python_callable=extract_window,
        doc_md=(
            "Extrai registros da janela temporal (business_date = D-1) com "
            "lookback de 7 dias para capturar registros tardios."
        ),
    )

    process = PythonOperator(
        task_id="process_with_spark",
        python_callable=process_with_spark,
        doc_md=(
            "Job PySpark: deduplicação por order_id (latest wins), "
            "tagueamento de registros tardios e agregações analíticas."
        ),
    )

    persist = PythonOperator(
        task_id="persist_output",
        python_callable=persist_output,
        doc_md=(
            "Persiste saída analítica no SQLite (orders_analytical) "
            "e em arquivos Parquet. Operação idempotente (DELETE + INSERT)."
        ),
    )

    metrics = PythonOperator(
        task_id="log_execution_metrics",
        python_callable=log_execution_metrics,
        trigger_rule="all_done",    # Always runs, even on upstream failure
        doc_md=(
            "Registra métricas de execução em JSONL para observabilidade. "
            "Executa independentemente do status das tasks anteriores."
        ),
    )

    end = EmptyOperator(task_id="end")

    # Dependency chain
    start >> validate >> extract >> process >> persist >> metrics >> end
