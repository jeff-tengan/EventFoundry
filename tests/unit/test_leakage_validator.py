"""Unit tests for Leakage Validator."""

from __future__ import annotations

from datetime import datetime, timedelta

import polars as pl
import pytest

from src.features.leakage_validator import LeakageValidator


@pytest.mark.unit
class TestLeakageValidator:
    """Test suite for temporal leakage validation."""

    def test_init(self):
        """Test validator initialization."""
        validator = LeakageValidator(target_col="event_count")

        assert validator.target_col == "event_count"
        assert validator.entity_col == "entity_id"
        assert validator.time_col == "event_time"
        assert validator.validation_results == {}

    def test_validate_lag_features_correct(self):
        """Test validation of correctly implemented lag features."""
        validator = LeakageValidator()

        event_times = [datetime(2023, 1, 1) + timedelta(hours=i) for i in range(100)]
        df = pl.DataFrame({
            "event_time": event_times,
            "entity_id": [1] * 100,
            "event_count": list(range(100)),
        })
        df = df.with_columns([
            pl.col("event_count").shift(1).alias("lag_1h"),
            pl.col("event_count").shift(24).alias("lag_24h"),
        ])

        results = validator.validate_lag_features(df, ["lag_1h", "lag_24h"])

        assert results["lag_1h"] is True
        assert results["lag_24h"] is True

    def test_validate_lag_features_incorrect(self):
        """Test detection of incorrect lag features."""
        validator = LeakageValidator()

        event_times = [datetime(2023, 1, 1) + timedelta(hours=i) for i in range(100)]
        df = pl.DataFrame({
            "event_time": event_times,
            "entity_id": [1] * 100,
            "event_count": list(range(100)),
        })
        df = df.with_columns([
            pl.col("event_count").shift(-1).alias("lag_1h"),
        ])

        results = validator.validate_lag_features(df, ["lag_1h"])
        assert results["lag_1h"] is False

    def test_validate_temporal_ordering(self):
        """Test temporal ordering validation."""
        validator = LeakageValidator()

        event_times = [datetime(2023, 1, 1) + timedelta(hours=i) for i in range(100)]
        df = pl.DataFrame({
            "event_time": event_times,
            "entity_id": [1] * 50 + [2] * 50,
            "event_count": list(range(100)),
        }).sort("entity_id", "event_time")

        assert validator.validate_temporal_ordering(df) is True

    def test_validate_temporal_ordering_unsorted(self):
        """Test detection of incorrect temporal ordering."""
        validator = LeakageValidator()

        event_times = [datetime(2023, 1, 1) + timedelta(hours=i) for i in range(100)]
        df = pl.DataFrame({
            "event_time": event_times[::-1],
            "entity_id": [1] * 50 + [2] * 50,
            "event_count": list(range(100)),
        })

        assert validator.validate_temporal_ordering(df) is False

    def test_validate_train_test_split(self):
        """Test train/test split temporal validation."""
        validator = LeakageValidator()

        train_df = pl.DataFrame({
            "event_time": [datetime(2023, 1, i) for i in range(1, 16)],
            "entity_id": [1] * 15,
            "event_count": list(range(15)),
        })
        test_df = pl.DataFrame({
            "event_time": [datetime(2023, 1, i) for i in range(16, 32)],
            "entity_id": [1] * 16,
            "event_count": list(range(16)),
        })

        assert validator.validate_train_test_split(train_df, test_df) is True

    def test_validate_train_test_split_leakage(self):
        """Test detection of temporal leakage in split."""
        validator = LeakageValidator()

        train_df = pl.DataFrame({
            "event_time": [datetime(2023, 1, i) for i in range(16, 32)],
            "entity_id": [1] * 16,
            "event_count": list(range(16)),
        })
        test_df = pl.DataFrame({
            "event_time": [datetime(2023, 1, i) for i in range(1, 16)],
            "entity_id": [1] * 15,
            "event_count": list(range(15)),
        })

        assert validator.validate_train_test_split(train_df, test_df) is False

    def test_run_all_validations(self):
        """Test comprehensive validation."""
        validator = LeakageValidator()

        event_times = [datetime(2023, 1, 1) + timedelta(hours=i) for i in range(200)]
        df = pl.DataFrame({
            "event_time": event_times,
            "entity_id": [1] * 200,
            "event_count": list(range(200)),
        }).sort("entity_id", "event_time")
        df = df.with_columns([
            pl.col("event_count").shift(1).alias("lag_1h"),
            pl.col("event_count").shift(24).alias("lag_24h"),
        ])

        results = validator.run_all_validations(
            df,
            lag_cols=["lag_1h", "lag_24h"],
            rolling_cols=[],
        )

        assert "all_validations_passed" in results
        assert "detailed_results" in results

    def test_generate_report(self, tmp_path):
        """Test validation report generation."""
        validator = LeakageValidator()
        validator.validation_results = {
            "temporal_ordering": True,
            "lag_features": {"lag_1h": True, "lag_24h": True},
        }

        report_path = tmp_path / "validation_report.md"
        report = validator.generate_report(report_path)

        assert report_path.exists()
        assert "Validation Report" in report
        assert "temporal" in report.lower()
        assert "ordering" in report.lower()
