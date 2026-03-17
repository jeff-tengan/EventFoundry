"""Unit tests for Feature Factory."""

from __future__ import annotations

from datetime import datetime, timedelta
import time

import polars as pl
import pytest

from src.features.factory import FeatureFactory


@pytest.mark.unit
class TestFeatureFactory:
    """Test suite for feature generation."""

    def test_init(self, sample_config):
        """Test feature factory initialization."""
        factory = FeatureFactory(str(sample_config))

        assert factory.feature_config is not None
        assert factory.target_col == "event_count"
        assert factory.entity_col == "entity_id"
        assert factory.time_col == "event_time"
        assert len(factory.feature_config["lags"]) > 0

    def test_add_lag_features(self, sample_config, sample_timeseries):
        """Test lag feature generation."""
        factory = FeatureFactory(str(sample_config))

        df = sample_timeseries.sort("entity_id", "event_time")
        df_with_lags = factory._add_lag_features(df)

        assert "lag_1h" in df_with_lags.columns
        assert "lag_24h" in df_with_lags.columns
        assert "lag_168h" in df_with_lags.columns

        entity_data = df_with_lags.filter(pl.col("entity_id") == 100).sort("event_time")
        if len(entity_data) > 1:
            assert entity_data["lag_1h"][1] == entity_data["event_count"][0]

    def test_add_rolling_features(self, sample_config, sample_timeseries):
        """Test rolling window statistics."""
        factory = FeatureFactory(str(sample_config))

        df = sample_timeseries.sort("entity_id", "event_time")
        df_with_rolling = factory._add_rolling_features(df)

        assert "rolling_24h_mean" in df_with_rolling.columns
        assert "rolling_24h_std" in df_with_rolling.columns
        assert "rolling_168h_mean" in df_with_rolling.columns
        assert df_with_rolling["rolling_24h_mean"].dtype in [pl.Float64, pl.Float32]

    def test_add_calendar_features(self, sample_config, sample_timeseries):
        """Test calendar feature generation."""
        factory = FeatureFactory(str(sample_config))
        df_with_calendar = factory._add_calendar_features(sample_timeseries)

        assert "hour_of_day" in df_with_calendar.columns
        assert "day_of_week" in df_with_calendar.columns
        assert "is_weekend" in df_with_calendar.columns
        assert "month" in df_with_calendar.columns

        assert df_with_calendar["hour_of_day"].min() >= 0
        assert df_with_calendar["hour_of_day"].max() <= 23
        assert df_with_calendar["day_of_week"].min() >= 1
        assert df_with_calendar["day_of_week"].max() <= 7
        assert df_with_calendar["month"].min() >= 1
        assert df_with_calendar["month"].max() <= 12

    def test_add_fourier_features(self, sample_config, sample_timeseries):
        """Test Fourier seasonality features."""
        factory = FeatureFactory(str(sample_config))
        df_with_fourier = factory._add_fourier_features(sample_timeseries)

        assert "sin_hour_1" in df_with_fourier.columns
        assert "cos_hour_1" in df_with_fourier.columns
        assert "sin_week_1" in df_with_fourier.columns
        assert "cos_week_1" in df_with_fourier.columns

        assert df_with_fourier["sin_hour_1"].min() >= -1.01
        assert df_with_fourier["sin_hour_1"].max() <= 1.01
        assert df_with_fourier["cos_hour_1"].min() >= -1.01
        assert df_with_fourier["cos_hour_1"].max() <= 1.01

    def test_add_quality_flags(self, sample_config, sample_timeseries):
        """Test quality flag generation."""
        factory = FeatureFactory(str(sample_config))
        df_with_flags = factory._add_quality_flags(sample_timeseries)

        assert "series_length" in df_with_flags.columns
        assert "sparsity_ratio" in df_with_flags.columns
        assert "is_sparse_series" in df_with_flags.columns
        assert df_with_flags["sparsity_ratio"].min() >= 0
        assert df_with_flags["sparsity_ratio"].max() <= 1

    def test_generate_all_features(self, sample_config, sample_timeseries):
        """Test complete feature generation pipeline."""
        factory = FeatureFactory(str(sample_config))
        df_features = factory.generate_all_features(sample_timeseries)

        assert df_features.shape[1] > sample_timeseries.shape[1]
        assert df_features.shape[0] == sample_timeseries.shape[0]

        feature_list = factory.get_feature_list(df_features)
        assert len(feature_list["lag"]) > 0
        assert len(feature_list["rolling"]) > 0
        assert len(feature_list["calendar"]) > 0
        assert len(feature_list["fourier"]) > 0

    def test_get_feature_list(self, sample_config, sample_timeseries):
        """Test feature categorization."""
        factory = FeatureFactory(str(sample_config))
        df_features = factory.generate_all_features(sample_timeseries)
        feature_list = factory.get_feature_list(df_features)

        assert "target" in feature_list
        assert "identifiers" in feature_list
        assert "lag" in feature_list
        assert "rolling" in feature_list
        assert "calendar" in feature_list
        assert "fourier" in feature_list
        assert feature_list["target"] == ["event_count"]

    @pytest.mark.slow
    def test_feature_generation_performance(self, sample_config):
        """Test feature generation on larger dataset."""
        factory = FeatureFactory(str(sample_config))

        event_times = []
        entity_ids = []
        event_counts = []
        start_date = datetime(2023, 1, 1)

        for i in range(10_000):
            event_times.append(start_date + timedelta(hours=i % (24 * 30)))
            entity_ids.append(100 + (i % 50))
            event_counts.append(50 + (i % 100))

        df = pl.DataFrame({
            "event_time": event_times,
            "entity_id": entity_ids,
            "event_count": event_counts,
        })

        start = time.time()
        df_features = factory.generate_all_features(df)
        elapsed = time.time() - start

        assert elapsed < 10.0
        assert df_features.shape[0] == 10_000
