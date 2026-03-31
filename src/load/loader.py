"""
Persistence / Load Module
=========================
Persists the processed analytical output to:
  1. SQLite database table ``orders_analytical`` (primary storage)
  2. CSV file alongside the Parquet (human-readable inspection copy)

Idempotency strategy
---------------------
Before inserting, we DELETE the existing row for the target business_date.
This means any rerun of the pipeline for the same date is safe and produces
exactly the same result (no duplicate rows, no stale data).

    DELETE FROM orders_analytical WHERE business_date = ?
    INSERT INTO orders_analytical ...

This is equivalent to an upsert and is safe for SQLite (no ON CONFLICT
support for multi-column partial UPSERTs needed here because business_date
is the primary key of the analytical table).

Schema of orders_analytical
----------------------------
    business_date           DATE        PRIMARY KEY
    total_orders            INTEGER
    total_revenue           REAL
    unique_customers        INTEGER
    paid_orders             INTEGER
    pending_orders          INTEGER
    cancelled_orders        INTEGER
    late_arrival_count      INTEGER
    avg_order_value         REAL
    max_order_value         REAL
    min_order_value         REAL
    processed_at            TEXT
    pipeline_execution_date TEXT
"""

import logging
import sqlite3
from pathlib import Path
from typing import Dict

import pandas as pd

logger = logging.getLogger(__name__)

DDL_ORDERS_ANALYTICAL = """
CREATE TABLE IF NOT EXISTS orders_analytical (
    business_date           TEXT    NOT NULL PRIMARY KEY,
    total_orders            INTEGER,
    total_revenue           REAL,
    unique_customers        INTEGER,
    paid_orders             INTEGER,
    pending_orders          INTEGER,
    cancelled_orders        INTEGER,
    late_arrival_count      INTEGER,
    avg_order_value         REAL,
    max_order_value         REAL,
    min_order_value         REAL,
    processed_at            TEXT,
    pipeline_execution_date TEXT
)
"""


def persist_analytical_output(
    input_path: str,
    business_date: str,
) -> Dict:
    """
    Read the aggregated Parquet output from the Spark job and persist it
    to the analytical SQLite database.

    Parameters
    ----------
    input_path : str
        Base output directory (contains ``orders_analytical/`` sub-dir).
    business_date : str
        ISO date string (YYYY-MM-DD); used as the upsert key.

    Returns
    -------
    dict
        {"status": str, "rows_upserted": int, "db_path": str, "csv_path": str}
    """
    from config.settings import Settings  # noqa: PLC0415

    agg_parquet_dir = Path(input_path) / "orders_analytical"

    # Find the actual .parquet file inside the Spark output directory
    parquet_files = sorted(agg_parquet_dir.glob("*.parquet"))
    if not parquet_files:
        logger.warning("No Parquet files found at %s", agg_parquet_dir)
        return {"status": "empty", "rows_upserted": 0}

    df = pd.read_parquet(parquet_files[0])
    logger.info("Loaded %d aggregated rows from Parquet", len(df))

    # Ensure business_date column is a plain string (SQLite TEXT PK)
    df["business_date"] = df["business_date"].astype(str)

    # ------------------------------------------------------------------
    # Persist to SQLite — idempotent DELETE + INSERT
    # ------------------------------------------------------------------
    db_path = Settings.ANALYTICAL_DB_PATH
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(db_path)
    try:
        conn.execute(DDL_ORDERS_ANALYTICAL)

        # DELETE existing rows for this business_date (idempotent)
        deleted = conn.execute(
            "DELETE FROM orders_analytical WHERE business_date = ?",
            (business_date,),
        ).rowcount
        if deleted:
            logger.info(
                "Deleted %d existing row(s) for business_date=%s before reinsert",
                deleted,
                business_date,
            )

        # INSERT new aggregated row(s)
        df.to_sql(
            Settings.ANALYTICAL_TABLE,
            conn,
            if_exists="append",
            index=False,
        )
        conn.commit()
        logger.info(
            "Upserted %d row(s) into %s | business_date=%s",
            len(df),
            Settings.ANALYTICAL_TABLE,
            business_date,
        )
    finally:
        conn.close()

    # ------------------------------------------------------------------
    # Write human-readable CSV for quick inspection
    # ------------------------------------------------------------------
    csv_path = Path(input_path) / "orders_analytical.csv"
    df.to_csv(str(csv_path), index=False)
    logger.info("CSV written | path=%s", csv_path)

    return {
        "status": "success",
        "rows_upserted": len(df),
        "db_path": db_path,
        "csv_path": str(csv_path),
    }
