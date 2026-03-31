"""
Data Extraction Module
======================
Responsible for reading raw transactional data from the SQLite source
and writing it to a staging area (CSV) for downstream PySpark processing.

Design decisions
----------------
1. **Temporal window**: We query by `business_date` (the date the transaction
   occurred in the business domain), not by `ingested_at`.  This ensures we
   always process a complete logical day regardless of when the records were
   actually ingested.

2. **Late-arrival awareness**: Records with `business_date = D-1` may arrive
   hours or even days after D-1 (e.g. source system retries, batch delays).
   The extractor captures *all* records for the target `business_date` without
   a ceiling on `ingested_at`, so late records picked up on subsequent runs
   will be included.  The lookback parameter is retained for future use when
   a separate incremental ingestion layer tracks `max_ingested_at` watermarks.

3. **Staging format — CSV**: Chosen for simplicity and human-readability.
   In production this would be Parquet/ORC for schema enforcement and
   compression efficiency.

4. **No deduplication here**: Deduplication is intentionally deferred to the
   PySpark layer where Window functions can operate efficiently at scale.
"""

import logging
import os
import sqlite3
from datetime import date, timedelta
from pathlib import Path
from typing import Dict

import pandas as pd

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def validate_source_db() -> Dict:
    """
    Validate that the source SQLite database is accessible.

    Returns
    -------
    dict
        {"success": bool, "message": str}
    """
    # Import here so the module can be imported before Airflow injects the
    # PYTHONPATH (unit-test friendly).
    from config.settings import Settings  # noqa: PLC0415

    db_path = Settings.SOURCE_DB_PATH

    if not os.path.exists(db_path):
        return {
            "success": False,
            "message": f"Database not found at: {db_path}",
        }

    try:
        conn = sqlite3.connect(db_path)
        cursor = conn.execute(
            f"SELECT COUNT(*) FROM {Settings.SOURCE_TABLE}"  # noqa: S608
        )
        count = cursor.fetchone()[0]
        conn.close()
        return {
            "success": True,
            "message": f"Database OK — total records: {count}",
        }
    except Exception as exc:  # noqa: BLE001
        return {"success": False, "message": f"Database error: {exc}"}


def extract_temporal_window(
    business_date: date,
    lookback_days: int = 7,
) -> Dict:
    """
    Extract all records for *business_date* from orders_raw.

    The query fetches every row whose ``business_date`` matches the target
    date, regardless of ``ingested_at``.  This guarantees completeness for
    the business day being processed: an order that occurred on 2026-03-15
    but was ingested on 2026-03-17 will be captured when we (re)process
    2026-03-15.

    Parameters
    ----------
    business_date : date
        Target business date (D-1 relative to pipeline execution date).
    lookback_days : int
        Kept for API compatibility and future use with watermark-based
        incremental ingestion.  Not used in the current query.

    Returns
    -------
    dict
        {
          "output_path": str,       # path to the staging CSV
          "row_count": int,
          "business_date": str,
          "late_arrivals": int,     # rows where ingested_at > business_date + 1d
        }
    """
    from config.settings import Settings  # noqa: PLC0415

    db_path = Settings.SOURCE_DB_PATH
    business_date_str = str(business_date)

    # Use Settings.SOURCE_TABLE so the table name is a single source of truth.
    # The table name is "orders_raw" as defined in config/settings.py.
    query = f"""
        SELECT
            event_id,
            order_id,
            customer_id,
            status,
            amount,
            business_date,
            ingested_at,
            source_file
        FROM {Settings.SOURCE_TABLE}
        WHERE business_date = ?
        ORDER BY ingested_at ASC
    """  # noqa: S608

    logger.info(
        "Querying source | business_date=%s | db=%s",
        business_date_str,
        db_path,
    )

    conn = sqlite3.connect(db_path)
    df = pd.read_sql_query(query, conn, params=(business_date_str,))
    conn.close()

    logger.info("Raw rows extracted: %d", len(df))

    # -----------------------------------------------------------------------
    # Identify late arrivals for logging/metrics
    # (ingested more than 1 day after the business_date)
    # -----------------------------------------------------------------------
    late_count = 0
    if not df.empty:
        df["ingested_at_dt"] = pd.to_datetime(df["ingested_at"])
        cutoff = pd.Timestamp(business_date) + pd.Timedelta(days=1)
        late_mask = df["ingested_at_dt"] > cutoff
        late_count = int(late_mask.sum())
        df = df.drop(columns=["ingested_at_dt"])

        if late_count:
            logger.warning(
                "Late-arriving records detected | count=%d | business_date=%s",
                late_count,
                business_date_str,
            )

    # -----------------------------------------------------------------------
    # Write to staging CSV (idempotent: overwrites previous run for same date)
    # -----------------------------------------------------------------------
    output_dir = Path(Settings.STAGING_PATH) / business_date_str
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = str(output_dir / "extracted.csv")

    df.to_csv(output_path, index=False)
    logger.info("Staging file written | path=%s | rows=%d", output_path, len(df))

    return {
        "output_path": output_path,
        "row_count": len(df),
        "business_date": business_date_str,
        "late_arrivals": late_count,
    }
