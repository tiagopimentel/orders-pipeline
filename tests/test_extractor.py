"""
Unit tests — Extractor module
===============================
Tests validate_source_db() and extract_temporal_window() in isolation
using a temporary SQLite database (no Airflow dependency required).
"""

import os
import sqlite3
import tempfile
from datetime import date
from pathlib import Path
from unittest.mock import patch

import pytest


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def temp_db(tmp_path):
    """Create a temporary SQLite database with representative orders_raw data."""
    db_path = str(tmp_path / "test_orders.db")

    conn = sqlite3.connect(db_path)
    conn.execute("""
        CREATE TABLE orders_raw (
            event_id      INTEGER PRIMARY KEY,
            order_id      INTEGER,
            customer_id   INTEGER,
            status        TEXT,
            amount        REAL,
            business_date DATE,
            ingested_at   TIMESTAMP,
            source_file   TEXT
        )
    """)
    conn.executemany(
        "INSERT INTO orders_raw VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        [
            # 2026-03-15 records (3 rows, including 1 duplicate of order 1001)
            (1, 1001, 501, "paid",    120.0, "2026-03-15", "2026-03-15 08:00:00", "batch_001"),
            (2, 1002, 502, "paid",     80.0, "2026-03-15", "2026-03-15 08:01:00", "batch_001"),
            (3, 1001, 501, "paid",    120.0, "2026-03-15", "2026-03-15 08:05:00", "batch_001_retry"),
            # Late arrival for 2026-03-15 ingested on 2026-03-17 (> D+1)
            (4, 1003, 503, "pending", 200.0, "2026-03-15", "2026-03-17 10:00:00", "batch_late"),
            # Different business_date — should NOT appear in 2026-03-15 extraction
            (5, 2001, 601, "paid",    350.0, "2026-03-14", "2026-03-14 07:00:00", "batch_002"),
        ],
    )
    conn.commit()
    conn.close()
    return db_path


@pytest.fixture
def patched_settings(temp_db, tmp_path):
    """Patch Settings so modules use the temp paths."""
    staging_path = str(tmp_path / "staging")
    with (
        patch("config.settings.Settings.SOURCE_DB_PATH", temp_db),
        patch("config.settings.Settings.STAGING_PATH", staging_path),
    ):
        yield {"db_path": temp_db, "staging_path": staging_path}


# ---------------------------------------------------------------------------
# validate_source_db
# ---------------------------------------------------------------------------


class TestValidateSourceDb:
    def test_returns_success_for_existing_db(self, patched_settings):
        from src.extract.extractor import validate_source_db

        result = validate_source_db()

        assert result["success"] is True
        assert "OK" in result["message"]

    def test_returns_failure_for_missing_db(self, tmp_path):
        missing = str(tmp_path / "nonexistent.db")
        with patch("config.settings.Settings.SOURCE_DB_PATH", missing):
            from src.extract.extractor import validate_source_db

            result = validate_source_db()

        assert result["success"] is False
        assert "not found" in result["message"].lower()

    def test_message_includes_record_count(self, patched_settings):
        from src.extract.extractor import validate_source_db

        result = validate_source_db()
        # There are 5 records in the fixture
        assert "5" in result["message"]


# ---------------------------------------------------------------------------
# extract_temporal_window
# ---------------------------------------------------------------------------


class TestExtractTemporalWindow:
    def test_returns_correct_row_count(self, patched_settings):
        from src.extract.extractor import extract_temporal_window

        result = extract_temporal_window(
            business_date=date(2026, 3, 15),
            lookback_days=7,
        )

        # 4 rows for 2026-03-15 (events 1, 2, 3, 4); event 5 is 2026-03-14
        assert result["row_count"] == 4

    def test_output_csv_is_created(self, patched_settings):
        from src.extract.extractor import extract_temporal_window

        result = extract_temporal_window(
            business_date=date(2026, 3, 15),
            lookback_days=7,
        )

        assert os.path.exists(result["output_path"])

    def test_business_date_in_result(self, patched_settings):
        from src.extract.extractor import extract_temporal_window

        result = extract_temporal_window(
            business_date=date(2026, 3, 15),
            lookback_days=7,
        )

        assert result["business_date"] == "2026-03-15"

    def test_late_arrival_detection(self, patched_settings):
        from src.extract.extractor import extract_temporal_window

        result = extract_temporal_window(
            business_date=date(2026, 3, 15),
            lookback_days=7,
        )

        # event_id=4 has ingested_at=2026-03-17, business_date=2026-03-15
        # D+1 cutoff = 2026-03-16; 2026-03-17 > 2026-03-16 → late arrival
        assert result["late_arrivals"] == 1

    def test_empty_result_for_date_with_no_data(self, patched_settings):
        from src.extract.extractor import extract_temporal_window

        result = extract_temporal_window(
            business_date=date(2099, 1, 1),
            lookback_days=7,
        )

        assert result["row_count"] == 0

    def test_staging_file_contains_correct_columns(self, patched_settings):
        import pandas as pd

        from src.extract.extractor import extract_temporal_window

        result = extract_temporal_window(
            business_date=date(2026, 3, 15),
            lookback_days=7,
        )

        df = pd.read_csv(result["output_path"])
        expected_cols = {
            "event_id", "order_id", "customer_id", "status",
            "amount", "business_date", "ingested_at", "source_file",
        }
        assert expected_cols.issubset(set(df.columns))
