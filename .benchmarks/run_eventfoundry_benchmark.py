"""Benchmark the optimized EventFoundry pipeline on synthetic data."""

from __future__ import annotations

import argparse
import gc
import json
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Tuple

import numpy as np
import polars as pl
import psutil
import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.data.catalog import DuckDBCatalog
from src.data.aggregator import TimeSeriesAggregator
from src.features.factory import FeatureFactory


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run EventFoundry optimization benchmark.")
    parser.add_argument("--rows", type=int, default=250_000, help="Synthetic event rows to generate")
    parser.add_argument("--entities", type=int, default=64, help="Number of entity IDs to simulate")
    parser.add_argument(
        "--entity-batch-size",
        type=int,
        default=16,
        help="Entity batch size for low-memory features",
    )
    parser.add_argument(
        "--output-dir",
        default=".benchmarks/results",
        help="Directory used to write benchmark artifacts"
    )
    return parser.parse_args()


def process_memory_mb() -> float:
    return psutil.Process().memory_info().rss / 1024**2


def measure(label: str, func, *args, **kwargs) -> Tuple[Any, Dict[str, float]]:
    gc.collect()
    start_memory = process_memory_mb()
    start = time.perf_counter()
    result = func(*args, **kwargs)
    duration = time.perf_counter() - start
    end_memory = process_memory_mb()

    return result, {
        "label": label,
        "duration_seconds": round(duration, 3),
        "memory_delta_mb": round(end_memory - start_memory, 2),
        "end_memory_mb": round(end_memory, 2),
    }


def generate_synthetic_data(rows: int, entities: int) -> pl.DataFrame:
    """Generate synthetic operational events with realistic-enough columns."""
    base = np.datetime64("2023-01-01T00:00:00")
    hourly_offsets = np.arange(rows) % (24 * 60)
    occurred_at = (base + hourly_offsets.astype("timedelta64[h]")).astype("datetime64[us]")
    resolved_at = (
        occurred_at + ((15 + (np.arange(rows) % 45)).astype("timedelta64[m]"))
    ).astype("datetime64[us]")

    entity_ids = 1 + (np.arange(rows) % entities)
    value_component = (np.arange(rows) % 25).astype(np.float64)

    df = pl.DataFrame({
        "occurred_at": occurred_at,
        "resolved_at": resolved_at,
        "service_area_id": entity_ids,
        "channel_id": 1 + (np.arange(rows) % 4),
        "cycle_time_minutes": 5.0 + ((np.arange(rows) % 18) * 1.25),
        "event_value": 10.0 + value_component,
        "priority_score": 1.0 + (np.arange(rows) % 5),
    })

    return df


def write_raw_partitions(df: pl.DataFrame, raw_dir: Path) -> int:
    """Write the synthetic dataset partitioned by year/month."""
    raw_dir.mkdir(parents=True, exist_ok=True)
    partitioned = df.with_columns([
        pl.col("occurred_at").dt.year().alias("year"),
        pl.col("occurred_at").dt.month().alias("month"),
    ])

    partitions = partitioned.partition_by(["year", "month"], as_dict=True)

    for (year, month), part in partitions.items():
        output_path = raw_dir / str(year) / f"{month:02d}" / f"service_events_{year}-{month:02d}.parquet"
        output_path.parent.mkdir(parents=True, exist_ok=True)
        part.drop(["year", "month"]).write_parquet(output_path)

    return len(partitions)


def build_config(workspace: Path, entity_batch_size: int) -> Path:
    """Create a standalone config for the benchmark workspace."""
    config = {
        "project": {
            "name": "EventFoundry",
            "slug": "eventfoundry",
        },
        "data": {
            "raw_data_path": str(workspace / "data" / "raw"),
            "processed_path": str(workspace / "data" / "processed"),
            "features_path": str(workspace / "data" / "features"),
            "splits_path": str(workspace / "data" / "splits"),
            "catalog_db": str(workspace / "data" / "catalog.duckdb"),
            "source": {
                "kind": "http_pattern",
                "download": {
                    "base_url": "https://example.com/data",
                    "filename_template": "service_events_{year}-{month:02d}.parquet",
                    "local_path_template": "{year}/{month:02d}/{filename}",
                    "parameters": {
                        "year": [2023],
                        "month": [1, 2, 3],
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
            "models_path": str(workspace / "models"),
            "reports_path": str(workspace / "reports"),
        },
        "logging": {
            "level": "INFO",
            "file": str(workspace / "logs" / "benchmark.log"),
        },
        "performance": {
            "max_memory_gb": 8,
            "low_memory_mode": True,
            "lazy_evaluation": True,
            "entity_batch_size": entity_batch_size,
            "validation_sample_entities": 5,
            "use_connection_pool": False,
            "connection_pool_size": 2,
            "duckdb_memory_limit": "2GB",
            "duckdb_threads": 2,
            "duckdb_temp_directory": str(workspace / "data" / "temp"),
            "duckdb_row_group_size": 100_000,
            "n_jobs": -1,
        },
    }

    config_path = workspace / "benchmark_config.yaml"
    with open(config_path, "w", encoding="utf-8") as f:
        yaml.safe_dump(config, f, sort_keys=False)

    return config_path


def collect_parquet_stats(parquet_path: Path) -> Dict[str, Any]:
    """Read only lightweight metadata from parquet outputs."""
    df = pl.read_parquet(parquet_path)
    return {
        "rows": len(df),
        "columns": len(df.columns),
        "entities": int(df["entity_id"].n_unique()) if "entity_id" in df.columns else None,
    }


def run_benchmark(rows: int, entities: int, entity_batch_size: int, output_dir: Path) -> Dict[str, Any]:
    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    run_dir = output_dir / f"benchmark_{run_id}"
    run_dir.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="eventfoundry_benchmark_") as temp_workspace:
        workspace = Path(temp_workspace)
        config_path = build_config(workspace, entity_batch_size)
        raw_dir = workspace / "data" / "raw"
        processed_dir = workspace / "data" / "processed"
        features_dir = workspace / "data" / "features"

        synthetic_df, generation_metrics = measure(
            "generate_synthetic_data",
            generate_synthetic_data,
            rows,
            entities,
        )

        _, write_metrics = measure("write_raw_partitions", write_raw_partitions, synthetic_df, raw_dir)

        catalog = DuckDBCatalog(str(config_path))
        _, catalog_metrics = measure("catalog_register", catalog.register_parquet_files)
        catalog_report = catalog.get_data_quality_report()
        catalog.close()

        aggregator = TimeSeriesAggregator(str(config_path))
        timeseries_path = processed_dir / "timeseries.parquet"
        _, aggregation_metrics = measure(
            "aggregate_to_hourly",
            aggregator.aggregate_to_hourly,
            timeseries_path,
            streaming=True,
        )
        aggregation_stats = aggregator.get_statistics(timeseries_path)

        factory = FeatureFactory(str(config_path))
        timeseries_df = pl.read_parquet(timeseries_path)

        in_memory_features, features_in_memory_metrics = measure(
            "features_in_memory",
            factory.generate_all_features,
            timeseries_df,
        )
        in_memory_path = features_dir / "features_in_memory.parquet"
        _, write_in_memory_metrics = measure(
            "save_features_in_memory",
            factory.save_features,
            in_memory_features,
            in_memory_path,
        )

        batched_path = features_dir / "features_batched.parquet"
        _, batched_metrics = measure(
            "features_batched",
            factory.generate_features_from_parquet,
            timeseries_path,
            batched_path,
            entity_batch_size=entity_batch_size,
            streaming=True,
        )

        in_memory_stats = collect_parquet_stats(in_memory_path)
        batched_stats = collect_parquet_stats(batched_path)

        report = {
            "dataset": {
                "rows": rows,
                "entities": entities,
                "raw_partitions": len(list(raw_dir.rglob("*.parquet"))),
                "catalog_total_rows": catalog_report["overall"]["total_rows"],
                "timeseries_rows": aggregation_stats["overall"]["total_records"],
            },
            "metrics": {
                "generate_data": generation_metrics,
                "write_raw_partitions": write_metrics,
                "catalog_register": catalog_metrics,
                "aggregate_to_hourly": aggregation_metrics,
                "features_in_memory": features_in_memory_metrics,
                "save_features_in_memory": write_in_memory_metrics,
                "features_batched": batched_metrics,
            },
            "outputs": {
                "timeseries": aggregation_stats["overall"],
                "features_in_memory": in_memory_stats,
                "features_batched": batched_stats,
            },
            "comparison": {
                "batched_vs_in_memory_duration_ratio": round(
                    batched_metrics["duration_seconds"] / features_in_memory_metrics["duration_seconds"],
                    3,
                ) if features_in_memory_metrics["duration_seconds"] else None,
                "batched_vs_in_memory_memory_delta_ratio": round(
                    batched_metrics["memory_delta_mb"] / features_in_memory_metrics["memory_delta_mb"],
                    3,
                ) if features_in_memory_metrics["memory_delta_mb"] else None,
                "entity_batch_size": entity_batch_size,
            },
        }

        json_path = run_dir / "benchmark_report.json"
        md_path = run_dir / "benchmark_report.md"

        with open(json_path, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)

        markdown_lines = [
            "# EventFoundry Optimization Benchmark",
            "",
            f"- Rows: {rows:,}",
            f"- Entities: {entities}",
            f"- Entity batch size: {entity_batch_size}",
            "",
            "## Timing",
            "",
            f"- Catalog register: {catalog_metrics['duration_seconds']}s",
            f"- Aggregate to hourly: {aggregation_metrics['duration_seconds']}s",
            f"- Features in memory: {features_in_memory_metrics['duration_seconds']}s",
            f"- Features batched: {batched_metrics['duration_seconds']}s",
            "",
            "## Memory Delta",
            "",
            f"- Features in memory: {features_in_memory_metrics['memory_delta_mb']} MB",
            f"- Features batched: {batched_metrics['memory_delta_mb']} MB",
            "",
            "## Output Checks",
            "",
            f"- Timeseries rows: {aggregation_stats['overall']['total_records']}",
            f"- In-memory feature rows: {in_memory_stats['rows']}",
            f"- Batched feature rows: {batched_stats['rows']}",
            f"- In-memory feature columns: {in_memory_stats['columns']}",
            f"- Batched feature columns: {batched_stats['columns']}",
        ]

        with open(md_path, "w", encoding="utf-8") as f:
            f.write("\n".join(markdown_lines))

        return {
            "report": report,
            "json_path": json_path,
            "markdown_path": md_path,
            "run_dir": run_dir,
        }


def main():
    args = parse_args()
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    result = run_benchmark(args.rows, args.entities, args.entity_batch_size, output_dir)

    print("Benchmark completed")
    print(f"Report JSON: {result['json_path']}")
    print(f"Report Markdown: {result['markdown_path']}")
    print(json.dumps(result["report"]["comparison"], indent=2))


if __name__ == "__main__":
    main()
