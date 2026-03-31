"""
Initialize Source Database
===========================
Creates the orders_raw SQLite table and populates it with sample data.

IMPORTANT — data generation strategy
--------------------------------------
The sample rows are generated DYNAMICALLY based on today's date so that the
pipeline's 7-day catchup window always finds data, regardless of when this
script is run.

For each of the past 8 business_dates (today-8 to today-1) we insert:
  - 3 on-time orders         (ingested on the same business_date)
  - 1 exact duplicate/retry  (same order_id, different event, 5 min later)
  - 1 status update          (order arrives as pending, updated next day)
  - 1 late arrival           (ingested 2 days after business_date)

This guarantees that every DagRun in the catchup window (business_date = D-1)
will find rows in orders_raw and generate Parquet output.

Run once before activating the DAG:
    python scripts/init_db.py
(The docker-compose airflow-init service calls this automatically.)
"""

import os
import sqlite3
import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from config.settings import Settings  # noqa: E402


# ---------------------------------------------------------------------------
# DDL
# ---------------------------------------------------------------------------

DDL_ORDERS_RAW = """
CREATE TABLE IF NOT EXISTS orders_raw (
    event_id      INTEGER NOT NULL,
    order_id      INTEGER NOT NULL,
    customer_id   INTEGER NOT NULL,
    status        TEXT    NOT NULL,
    amount        REAL    NOT NULL,
    business_date DATE    NOT NULL,
    ingested_at   TIMESTAMP NOT NULL,
    source_file   TEXT    NOT NULL,
    PRIMARY KEY (event_id)
)
"""

DDL_INDEX_BD  = "CREATE INDEX IF NOT EXISTS idx_orders_raw_business_date ON orders_raw(business_date)"
DDL_INDEX_OID = "CREATE INDEX IF NOT EXISTS idx_orders_raw_order_id      ON orders_raw(order_id)"

INSERT_SQL = """
INSERT OR REPLACE INTO orders_raw
    (event_id, order_id, customer_id, status, amount,
     business_date, ingested_at, source_file)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)
"""


# ---------------------------------------------------------------------------
# Dynamic data generation
# ---------------------------------------------------------------------------

def generate_sample_data() -> list:
    """
    Generate deterministic sample data for the last 8 business_dates.

    Uses arithmetic based on days_back so every run produces the same rows
    for the same calendar date (no random values).

    Scenarios covered per day
    --------------------------
    event 1: order A -- paid, on-time
    event 2: order B -- paid, on-time
    event 3: order C -- pending, on-time  (will be updated next day)
    event 4: order A -- paid, RETRY       (duplicate of event 1, +5 min)
    event 5: order C -- paid, UPDATE      (arrives next day, status paid)
    event 6: order D -- paid, LATE        (arrives 2 days after business_date)
    """
    today = date.today()
    rows = []
    event_id = 1

    for days_back in range(8, 0, -1):
        bd = today - timedelta(days=days_back)
        bd_str = str(bd)
        next_day = str(bd + timedelta(days=1))
        two_days_later = str(bd + timedelta(days=2))

        # Deterministic but varied values
        base_order = 10000 + days_back * 100
        base_cust  = 5000  + days_back * 10
        amt_a = round(100.00 + days_back * 10.50, 2)
        amt_b = round(75.00  + days_back * 5.25,  2)
        amt_c = round(200.00 + days_back * 8.00,  2)
        amt_d = round(150.00 + days_back * 3.75,  2)
        batch = f"batch_{bd_str}"

        # event 1: order A, paid, on-time
        rows.append((event_id, base_order,     base_cust,     "paid",    amt_a, bd_str, f"{bd_str} 08:00:00", batch))
        event_id += 1

        # event 2: order B, paid, on-time
        rows.append((event_id, base_order + 1, base_cust + 1, "paid",    amt_b, bd_str, f"{bd_str} 08:01:00", batch))
        event_id += 1

        # event 3: order C, pending, on-time
        rows.append((event_id, base_order + 2, base_cust + 2, "pending", amt_c, bd_str, f"{bd_str} 08:10:00", batch))
        event_id += 1

        # event 4: order A, RETRY (exact duplicate of event 1, 5 min later)
        rows.append((event_id, base_order,     base_cust,     "paid",    amt_a, bd_str, f"{bd_str} 08:05:00", f"{batch}_retry"))
        event_id += 1

        # event 5: order C, STATUS UPDATE (pending -> paid, arrives next day)
        rows.append((event_id, base_order + 2, base_cust + 2, "paid",    amt_c, bd_str, f"{next_day} 09:05:00", f"{batch}_update"))
        event_id += 1

        # event 6: order D, LATE ARRIVAL (ingested 2 days after business_date)
        rows.append((event_id, base_order + 3, base_cust + 3, "paid",    amt_d, bd_str, f"{two_days_later} 11:00:00", f"{batch}_late"))
        event_id += 1

    return rows


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    db_path = Settings.SOURCE_DB_PATH
    os.makedirs(os.path.dirname(db_path), exist_ok=True)

    conn = sqlite3.connect(db_path)
    try:
        conn.execute(DDL_ORDERS_RAW)
        conn.execute(DDL_INDEX_BD)
        conn.execute(DDL_INDEX_OID)

        data = generate_sample_data()
        conn.executemany(INSERT_SQL, data)
        conn.commit()

        count = conn.execute("SELECT COUNT(*) FROM orders_raw").fetchone()[0]
        dates = conn.execute(
            "SELECT DISTINCT business_date FROM orders_raw ORDER BY business_date"
        ).fetchall()

        print(f"\n  Source database initialised: {db_path}")
        print(f"    Records inserted   : {count}")
        print(f"    Business dates     : {', '.join(r[0] for r in dates)}")
        print(f"\n    Pipeline processes D-1 to D-7 from today = {date.today()}")
        print(f"    All dates above will have data available for processing.")

        # Sample preview (first 12 rows)
        rows = conn.execute(
            "SELECT * FROM orders_raw ORDER BY business_date, ingested_at LIMIT 12"
        ).fetchall()
        header = (
            f"{'eid':>4}  {'oid':>6}  {'cid':>5}  "
            f"{'status':>9}  {'amount':>8}  {'business_date':>13}  "
            f"{'ingested_at':>20}  source_file"
        )
        print(f"\n{header}")
        print("-" * len(header))
        for r in rows:
            print(
                f"{r[0]:>4}  {r[1]:>6}  {r[2]:>5}  {r[3]:>9}  "
                f"{r[4]:>8.2f}  {r[5]:>13}  {r[6]:>20}  {r[7]}"
            )
        if count > 12:
            print(f"    ... and {count - 12} more rows")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
