"""Integration test for end-to-end pipeline."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest


@pytest.mark.integration
@pytest.mark.slow
class TestPipelineIntegration:
    """Integration tests for complete pipeline execution."""

    def test_pipeline_sample_execution(self, sample_config, sample_event_data, test_data_dir):
        """Test end-to-end pipeline execution with a non-taxi domain schema."""
        from src.data.aggregator import TimeSeriesAggregator
        from src.data.catalog import DuckDBCatalog
        from src.features.factory import FeatureFactory
        from src.features.leakage_validator import LeakageValidator

        raw_dir = test_data_dir / "raw" / "2023" / "01"
        raw_dir.mkdir(parents=True, exist_ok=True)
        test_file = raw_dir / "service_events_2023-01.parquet"
        sample_event_data.write_parquet(test_file)

        catalog = DuckDBCatalog(str(sample_config))
        catalog.register_parquet_files([test_file])

        report = catalog.get_data_quality_report()
        assert report["overall"]["file_count"] >= 1
        assert report["overall"]["total_rows"] == len(sample_event_data)
        catalog.close()

        aggregator = TimeSeriesAggregator(str(sample_config))
        output_path = test_data_dir / "processed" / "timeseries.parquet"
        result_path = aggregator.aggregate_to_hourly(output_path)

        assert result_path.exists()

        ts_df = pl.read_parquet(result_path)
        assert "event_time" in ts_df.columns
        assert "entity_id" in ts_df.columns
        assert "event_count" in ts_df.columns
        assert "avg_cycle_time" in ts_df.columns
        assert len(ts_df) > 0

        factory = FeatureFactory(str(sample_config))
        df_features = factory.generate_all_features(ts_df)

        assert df_features.shape[0] == ts_df.shape[0]
        assert df_features.shape[1] > ts_df.shape[1]

        features_path = test_data_dir / "features" / "features.parquet"
        factory.save_features(df_features, features_path)
        assert features_path.exists()

        validator = LeakageValidator("event_count", "entity_id", "event_time")
        feature_list = factory.get_feature_list(df_features)

        results = validator.run_all_validations(
            df_features,
            lag_cols=feature_list.get("lag", []),
            rolling_cols=feature_list.get("rolling", []),
        )

        assert results["all_validations_passed"] is True

    def test_checkpoint_resume(self, sample_config, sample_event_data, test_data_dir):
        """Test pipeline checkpoint and resume functionality."""
        from src.utils.checkpoint import CheckpointManager

        checkpoint_mgr = CheckpointManager(test_data_dir / "checkpoints")
        steps = ["download", "catalog", "aggregate", "features"]

        for step in steps[:2]:
            checkpoint_mgr.mark_step_completed(step, metadata={"status": "ok"})

        next_step = checkpoint_mgr.get_next_step(steps)
        assert next_step == "aggregate"

        for step in steps[2:]:
            checkpoint_mgr.mark_step_completed(step)

        next_step = checkpoint_mgr.get_next_step(steps)
        assert next_step is None

        checkpoint_mgr.clear_checkpoint()
        next_step = checkpoint_mgr.get_next_step(steps)
        assert next_step == "download"

    def test_memory_monitoring(self):
        """Test memory monitoring during processing."""
        from src.utils.memory import MemoryMonitor

        monitor = MemoryMonitor(threshold_gb=1.0)

        memory_ok = monitor.check_memory("test_operation")
        assert memory_ok is True

        info = monitor.get_memory_info()
        assert "total_gb" in info
        assert "available_gb" in info
        assert info["total_gb"] > 0

        batch_size = monitor.suggest_batch_size()
        assert batch_size >= 10_000
        assert batch_size <= 1_000_000
