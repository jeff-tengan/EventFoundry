"""Pytest configuration and shared fixtures."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
import shutil
import tempfile

import polars as pl
import pytest


@pytest.fixture(scope="session")
def test_data_dir():
    """Create temporary directory for test data."""
    temp_dir = Path(tempfile.mkdtemp(prefix="eventfoundry_test_"))
    yield temp_dir
    shutil.rmtree(temp_dir, ignore_errors=True)


@pytest.fixture(scope="session")
def sample_config(test_data_dir):
    """Create a multi-domain test configuration."""
    import yaml

    config = {
        "project": {
            "name": "EventFoundry",
            "slug": "eventfoundry",
        },
        "data": {
            "raw_data_path": str(test_data_dir / "raw"),
            "processed_path": str(test_data_dir / "processed"),
            "features_path": str(test_data_dir / "features"),
            "splits_path": str(test_data_dir / "splits"),
            "catalog_db": str(test_data_dir / "catalog_test.duckdb"),
            "source": {
                "kind": "http_pattern",
                "download": {
                    "base_url": "https://example.com/data",
                    "filename_template": "service_events_{year}-{month:02d}.parquet",
                    "local_path_template": "{year}/{month:02d}/{filename}",
                    "parameters": {
                        "year": [2023],
                        "month": [1],
                    },
                    "max_retries": 2,
                    "timeout_seconds": 30,
                },
            },
        },
        "schema": {
            "timestamp_column": "occurred_at",
            "entity_column": "service_area_id",
            "required_columns": [
                "occurred_at",
                "service_area_id",
                "cycle_time_minutes",
                "event_value",
            ],
            "column_types": {
                "occurred_at": "TIMESTAMP",
                "service_area_id": "BIGINT",
                "cycle_time_minutes": "DOUBLE",
                "event_value": "DOUBLE",
            },
        },
        "timeseries": {
            "entity_key": "entity_id",
            "time_key": "event_time",
            "target_column": "event_count",
            "frequency": "1h",
            "fill_missing": True,
            "fill_value": 0,
            "horizon_hours": 24,
            "derived_time_parts": ["year", "month", "day", "hour_of_day"],
            "aggregations": [
                {"name": "event_count", "aggregation": "count", "fill_value": 0},
                {
                    "name": "avg_cycle_time",
                    "aggregation": "avg",
                    "source_column": "cycle_time_minutes",
                    "fill_value": 0.0,
                },
                {
                    "name": "avg_event_value",
                    "aggregation": "avg",
                    "source_column": "event_value",
                    "fill_value": 0.0,
                },
            ],
        },
        "features": {
            "lags": [1, 24, 168],
            "rolling_windows": [
                {"window": 24, "stats": ["mean", "std"]},
                {"window": 168, "stats": ["mean", "std"]},
            ],
            "calendar": ["hour", "day_of_week", "is_weekend", "month"],
            "fourier": {
                "daily": {"period": 24, "order": 2},
                "weekly": {"period": 168, "order": 1},
            },
            "quality_thresholds": {
                "min_series_length": 168,
                "max_sparsity": 0.7,
                "max_zero_streak": 48,
            },
        },
        "output": {
            "models_path": str(test_data_dir / "models"),
            "reports_path": str(test_data_dir / "reports"),
        },
        "performance": {
            "low_memory_mode": True,
            "entity_batch_size": 16,
            "validation_sample_entities": 3,
            "duckdb_memory_limit": "1GB",
            "duckdb_threads": 2,
            "duckdb_temp_directory": str(test_data_dir / "temp"),
        },
        "logging": {
            "level": "INFO",
            "file": str(test_data_dir / "test.log"),
        },
    }

    config_path = test_data_dir / "test_config.yaml"
    with open(config_path, "w", encoding="utf-8") as f:
        yaml.safe_dump(config, f, sort_keys=False)

    return config_path


@pytest.fixture
def sample_event_data():
    """Generate sample event data for testing."""
    n_rows = 1000
    start_date = datetime(2023, 1, 1)
    timestamps = [start_date + timedelta(hours=i % (24 * 7)) for i in range(n_rows)]

    data = {
        "occurred_at": timestamps,
        "resolved_at": [t + timedelta(minutes=15 + (i % 45)) for i, t in enumerate(timestamps)],
        "service_area_id": [100 + (i % 50) for i in range(n_rows)],
        "channel_id": [1 + (i % 4) for i in range(n_rows)],
        "cycle_time_minutes": [5.0 + (i % 12) * 1.5 for i in range(n_rows)],
        "event_value": [25.0 + (i % 20) for i in range(n_rows)],
        "priority_score": [1.0 + (i % 5) for i in range(n_rows)],
    }

    return pl.DataFrame(data)


@pytest.fixture
def sample_timeseries():
    """Generate sample time series data for testing."""
    event_times = []
    entity_ids = []
    event_counts = []

    start_date = datetime(2023, 1, 1)
    n_hours = 24 * 7
    entities = [100, 101, 102]

    for hour_offset in range(n_hours):
        timestamp = start_date + timedelta(hours=hour_offset)
        for entity_id in entities:
            event_times.append(timestamp)
            entity_ids.append(entity_id)
            hour_of_day = timestamp.hour
            base_count = 50 if 8 <= hour_of_day <= 20 else 20
            event_counts.append(base_count + (hour_offset % 10))

    return pl.DataFrame({
        "event_time": event_times,
        "entity_id": entity_ids,
        "event_count": event_counts,
    })


@pytest.fixture
def mock_response():
    """Mock HTTP response for testing downloader."""

    class MockResponse:
        def __init__(self, content=b"test data", status_code=200):
            self.content = content
            self.status_code = status_code
            self.headers = {"content-length": str(len(content))}

        def raise_for_status(self):
            if self.status_code >= 400:
                raise Exception(f"HTTP {self.status_code}")

        def iter_content(self, chunk_size=8192):
            for i in range(0, len(self.content), chunk_size):
                yield self.content[i:i + chunk_size]

    return MockResponse
