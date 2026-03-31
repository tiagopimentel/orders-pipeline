"""
Observability / Metrics Module
================================
Records pipeline execution metrics to a JSONL file for lightweight
observability without requiring an external monitoring system.

Each pipeline run appends one JSON line to:
    output/metrics/pipeline_metrics.jsonl

The JSONL format is intentionally simple so it can be:
  - Ingested by log aggregators (Loki, CloudWatch Logs, etc.) in production
  - Queried with jq or pandas for local analysis
  - Replaced with a proper metrics backend (Prometheus, Datadog) later

Fields persisted
----------------
dag_id, run_id, business_date, execution_date,
extracted_rows, late_arrivals_extracted,
processed_rows, deduplicated_rows_removed, late_arrivals_tagged,
spark_status, logged_at
"""

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict

logger = logging.getLogger(__name__)


def log_pipeline_metrics(metrics: Dict) -> None:
    """
    Append a metrics entry to the JSONL metrics file.

    Parameters
    ----------
    metrics : dict
        Dictionary of pipeline run metrics collected by the
        log_execution_metrics Airflow task.
    """
    from config.settings import Settings  # noqa: PLC0415

    # Add wall-clock timestamp in UTC
    metrics["logged_at"] = datetime.now(tz=timezone.utc).isoformat()

    # Structured log at INFO for log aggregator ingestion
    logger.info("PIPELINE_METRICS | %s", json.dumps(metrics))

    # Persist to JSONL file
    metrics_dir = Path(Settings.METRICS_PATH)
    metrics_dir.mkdir(parents=True, exist_ok=True)

    metrics_file = metrics_dir / Settings.METRICS_FILE
    with open(metrics_file, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(metrics) + "\n")

    logger.info("Metrics appended to %s", metrics_file)


def read_metrics_history() -> list:
    """
    Read all historical metrics entries from the JSONL file.

    Returns
    -------
    list[dict]
        List of metrics dictionaries, ordered by insertion time.
    """
    from config.settings import Settings  # noqa: PLC0415

    metrics_file = Path(Settings.METRICS_PATH) / Settings.METRICS_FILE

    if not metrics_file.exists():
        return []

    entries = []
    with open(metrics_file, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                try:
                    entries.append(json.loads(line))
                except json.JSONDecodeError as exc:
                    logger.warning("Skipping malformed metrics line: %s", exc)

    return entries
