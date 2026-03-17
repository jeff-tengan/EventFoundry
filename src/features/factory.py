"""Feature factory for generating time series features."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

import duckdb
from loguru import logger
import numpy as np
import polars as pl
import pyarrow.parquet as pq
import yaml

from src.utils.benchmark import Benchmark
from src.utils.memory_guard import memory_guard


class FeatureFactory:
    """Generate forecasting features from a canonical time-series dataset."""

    def __init__(self, config_path: str = "config.yaml"):
        """Initialize feature factory with configuration."""
        with open(config_path, "r", encoding="utf-8") as f:
            self.config = yaml.safe_load(f)

        self.feature_config = self.config["features"]
        self.ts_config = self.config["timeseries"]
        self.performance_config = self.config.get("performance", {})
        self.target_col = self.ts_config.get("target_column", "event_count")
        self.entity_col = self.ts_config.get("entity_key", "entity_id")
        self.time_col = self.ts_config.get("time_key", "event_time")
        self.default_entity_batch_size = self.performance_config.get(
            "entity_batch_size",
            self.performance_config.get("zone_batch_size", 32),
        )
        self.duckdb_memory_limit = self.performance_config.get("duckdb_memory_limit", "2GB")
        self.duckdb_threads = self.performance_config.get("duckdb_threads")
        self.duckdb_temp_directory = Path(
            self.performance_config.get("duckdb_temp_directory", "data/temp")
        )
        self.duckdb_temp_directory.mkdir(parents=True, exist_ok=True)

        logger.info("FeatureFactory initialized")

    def _configure_duckdb(self, conn: duckdb.DuckDBPyConnection):
        """Apply the same low-memory settings used across the pipeline."""
        if self.duckdb_threads:
            conn.execute(f"SET threads TO {self.duckdb_threads}")
        conn.execute(f"SET memory_limit = '{self.duckdb_memory_limit}'")
        conn.execute(f"SET temp_directory = '{self.duckdb_temp_directory.as_posix()}'")

    @staticmethod
    def _quote_path(path: Path) -> str:
        """Escape filesystem paths for DuckDB SQL literals."""
        return str(path).replace("\\", "/").replace("'", "''")

    @staticmethod
    def _quote_identifier(identifier: str) -> str:
        """Escape SQL identifiers for DuckDB."""
        return '"' + identifier.replace('"', '""') + '"'

    @staticmethod
    def _sql_literal(value: Any) -> str:
        """Convert Python values into safe SQL literals."""
        if value is None:
            return "NULL"
        if isinstance(value, str):
            return "'" + value.replace("'", "''") + "'"
        return str(value)

    @staticmethod
    def _chunked(values: List[Any], chunk_size: int) -> Iterable[List[Any]]:
        """Yield values in fixed-size batches."""
        for start in range(0, len(values), chunk_size):
            yield values[start:start + chunk_size]

    def generate_all_features(self, timeseries_df: pl.DataFrame) -> pl.DataFrame:
        """Generate all features for time series data."""
        with Benchmark("generate_all_features", track_memory=True):
            df = timeseries_df.clone()
            df = df.sort(self.entity_col, self.time_col)

            logger.info("Generating lag features...")
            df = self._add_lag_features(df)

            logger.info("Generating rolling statistics...")
            df = self._add_rolling_features(df)

            logger.info("Generating calendar features...")
            df = self._add_calendar_features(df)

            logger.info("Generating Fourier seasonality features...")
            df = self._add_fourier_features(df)

            logger.info("Generating quality flags...")
            df = self._add_quality_flags(df)

            logger.success(f"Generated {df.shape[1]} total columns")
            return df

    def _add_lag_features(self, df: pl.DataFrame) -> pl.DataFrame:
        """Add lag features."""
        lags = self.feature_config["lags"]
        expressions = [
            pl.col(self.target_col)
            .shift(lag)
            .over(self.entity_col)
            .alias(f"lag_{lag}h")
            for lag in lags
        ]

        if expressions:
            df = df.with_columns(expressions)

        logger.debug(f"Added {len(lags)} lag features: {lags}")
        return df

    def _add_rolling_features(self, df: pl.DataFrame) -> pl.DataFrame:
        """Add rolling window statistics using only completed historical windows."""
        windows = self.feature_config["rolling_windows"]
        expressions = []

        for window_config in windows:
            window = window_config["window"]
            stats = window_config["stats"]

            for stat in stats:
                if stat == "mean":
                    expressions.append(
                        pl.col(self.target_col)
                        .rolling_mean(window_size=window)
                        .shift(1)
                        .over(self.entity_col)
                        .alias(f"rolling_{window}h_mean")
                    )
                elif stat == "std":
                    expressions.append(
                        pl.col(self.target_col)
                        .rolling_std(window_size=window)
                        .shift(1)
                        .over(self.entity_col)
                        .alias(f"rolling_{window}h_std")
                    )
                elif stat == "max":
                    expressions.append(
                        pl.col(self.target_col)
                        .rolling_max(window_size=window)
                        .shift(1)
                        .over(self.entity_col)
                        .alias(f"rolling_{window}h_max")
                    )
                elif stat == "min":
                    expressions.append(
                        pl.col(self.target_col)
                        .rolling_min(window_size=window)
                        .shift(1)
                        .over(self.entity_col)
                        .alias(f"rolling_{window}h_min")
                    )

        if expressions:
            df = df.with_columns(expressions)

        logger.debug(f"Added rolling features for windows: {[w['window'] for w in windows]}")
        return df

    def _add_calendar_features(self, df: pl.DataFrame) -> pl.DataFrame:
        """Add calendar-based features."""
        calendar_features = self.feature_config["calendar"]
        feature_cols = []

        if "hour" in calendar_features:
            feature_cols.append(pl.col(self.time_col).dt.hour().alias("hour_of_day"))
        if "day_of_week" in calendar_features:
            feature_cols.append(pl.col(self.time_col).dt.weekday().alias("day_of_week"))
        if "is_weekend" in calendar_features:
            feature_cols.append(
                (pl.col(self.time_col).dt.weekday().is_in([5, 6]))
                .cast(pl.Int8)
                .alias("is_weekend")
            )
        if "month" in calendar_features:
            feature_cols.append(pl.col(self.time_col).dt.month().alias("month"))
        if "day_of_month" in calendar_features:
            feature_cols.append(pl.col(self.time_col).dt.day().alias("day_of_month"))

        if feature_cols:
            df = df.with_columns(feature_cols)

        logger.debug(f"Added {len(feature_cols)} calendar features")
        return df

    def _add_fourier_features(self, df: pl.DataFrame) -> pl.DataFrame:
        """Add Fourier seasonality features."""
        fourier_config = self.feature_config.get("fourier", {})
        feature_cols = []
        hour_expr = pl.col(self.time_col).dt.hour()
        day_expr = pl.col(self.time_col).dt.weekday()

        if "daily" in fourier_config:
            period = fourier_config["daily"]["period"]
            order = fourier_config["daily"]["order"]

            for i in range(1, order + 1):
                feature_cols.append((2 * np.pi * i * hour_expr / period).sin().alias(f"sin_hour_{i}"))
                feature_cols.append((2 * np.pi * i * hour_expr / period).cos().alias(f"cos_hour_{i}"))

        if "weekly" in fourier_config:
            period = fourier_config["weekly"]["period"]
            order = fourier_config["weekly"]["order"]
            hour_of_week = (day_expr * 24) + hour_expr

            for i in range(1, order + 1):
                feature_cols.append((2 * np.pi * i * hour_of_week / period).sin().alias(f"sin_week_{i}"))
                feature_cols.append((2 * np.pi * i * hour_of_week / period).cos().alias(f"cos_week_{i}"))

        if feature_cols:
            df = df.with_columns(feature_cols)

        logger.debug(f"Added {len(feature_cols)} Fourier features")
        return df

    def _add_quality_flags(self, df: pl.DataFrame) -> pl.DataFrame:
        """Add data quality flags per entity."""
        thresholds = self.feature_config.get("quality_thresholds", {})

        entity_stats = df.group_by(self.entity_col).agg([
            pl.len().alias("series_length"),
            (pl.col(self.target_col) == 0).sum().alias("zero_count"),
            pl.col(self.target_col).max().alias("max_target"),
        ])

        entity_stats = entity_stats.with_columns([
            (pl.col("zero_count") / pl.col("series_length")).alias("sparsity_ratio")
        ])
        entity_stats = entity_stats.with_columns([
            (pl.col("sparsity_ratio") * 48).cast(pl.Int32).alias("max_zero_streak_approx")
        ])

        min_length = thresholds.get("min_series_length", 168)
        max_sparsity = thresholds.get("max_sparsity", 0.7)

        entity_stats = entity_stats.with_columns([
            (
                (pl.col("series_length") < min_length)
                | (pl.col("sparsity_ratio") > max_sparsity)
            ).cast(pl.Int8).alias("is_sparse_series")
        ])

        df = df.join(entity_stats, on=self.entity_col, how="left")
        logger.debug("Added quality flags")
        return df

    def _load_entity_ids(self, conn: duckdb.DuckDBPyConnection, input_path: Path) -> List[Any]:
        """Return distinct entities ordered for deterministic batch processing."""
        quoted_path = self._quote_path(input_path)
        entity_col = self._quote_identifier(self.entity_col)
        rows = conn.execute(f"""
            SELECT DISTINCT {entity_col}
            FROM read_parquet('{quoted_path}')
            ORDER BY {entity_col}
        """).fetchall()
        return [row[0] for row in rows]

    def _load_entity_batch(
        self,
        conn: duckdb.DuckDBPyConnection,
        input_path: Path,
        entity_ids: List[Any],
    ) -> pl.DataFrame:
        """Load a subset of entities into memory using DuckDB predicate pushdown."""
        quoted_path = self._quote_path(input_path)
        entity_col = self._quote_identifier(self.entity_col)
        time_col = self._quote_identifier(self.time_col)
        entity_list = ", ".join(self._sql_literal(entity_id) for entity_id in entity_ids)
        arrow_table = conn.execute(f"""
            SELECT *
            FROM read_parquet('{quoted_path}')
            WHERE {entity_col} IN ({entity_list})
            ORDER BY {entity_col}, {time_col}
        """).fetch_arrow_table()
        return pl.from_arrow(arrow_table)

    @memory_guard(max_memory_gb=4, fallback_to_streaming=True)
    def generate_features_from_parquet(
        self,
        input_path: Path,
        output_path: Path,
        entity_batch_size: Optional[int] = None,
        zone_batch_size: Optional[int] = None,
        streaming: bool = True,
    ) -> Path:
        """Generate features in entity batches to keep memory usage predictable."""
        del streaming

        input_path = Path(input_path)
        output_path = Path(output_path)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        entity_batch_size = entity_batch_size or zone_batch_size or self.default_entity_batch_size

        if output_path.exists():
            output_path.unlink()

        writer = None
        total_rows = 0
        total_batches = 0
        conn = duckdb.connect()

        try:
            self._configure_duckdb(conn)
            entity_ids = self._load_entity_ids(conn, input_path)

            if not entity_ids:
                raise ValueError(f"No entities found in time series file: {input_path}")

            with Benchmark("generate_features_from_parquet", track_memory=True):
                for batch_index, entity_batch in enumerate(
                    self._chunked(entity_ids, entity_batch_size),
                    start=1,
                ):
                    batch_df = self._load_entity_batch(conn, input_path, entity_batch)
                    if len(batch_df) == 0:
                        continue

                    batch_features = self.generate_all_features(batch_df)
                    arrow_table = batch_features.to_arrow()

                    if writer is None:
                        writer = pq.ParquetWriter(
                            str(output_path),
                            arrow_table.schema,
                            compression="snappy",
                        )

                    writer.write_table(arrow_table)
                    total_rows += len(batch_features)
                    total_batches += 1

                    logger.info(
                        f"Processed feature batch {batch_index} "
                        f"({len(entity_batch)} entities, {len(batch_features):,} rows)"
                    )
        finally:
            if writer is not None:
                writer.close()
            conn.close()

        logger.success(
            f"Features saved to: {output_path} "
            f"({total_rows:,} rows across {total_batches} batch(es))"
        )
        return output_path

    def save_features(self, df: pl.DataFrame, output_path: Path):
        """Save feature dataframe to parquet."""
        output_path.parent.mkdir(parents=True, exist_ok=True)
        df.write_parquet(output_path, compression="snappy", use_pyarrow=True)
        logger.success(f"Features saved to: {output_path}")

    def load_validation_sample(self, features_path: Path, max_entities: int = 5) -> pl.DataFrame:
        """Load a small subset of entities for low-memory leakage validation."""
        features_path = Path(features_path)
        conn = duckdb.connect()

        try:
            self._configure_duckdb(conn)
            entity_ids = self._load_entity_ids(conn, features_path)[:max_entities]
            if not entity_ids:
                return pl.DataFrame()
            return self._load_entity_batch(conn, features_path, entity_ids)
        finally:
            conn.close()

    def get_feature_list(self, df: pl.DataFrame) -> Dict[str, List[str]]:
        """Get categorized list of features."""
        cols = df.columns
        identifier_cols = [self.entity_col, self.time_col]
        quality_cols = [
            "series_length",
            "sparsity_ratio",
            "max_zero_streak_approx",
            "is_sparse_series",
        ]
        calendar_cols = ["hour_of_day", "day_of_week", "is_weekend", "month", "day_of_month"]

        return {
            "target": [self.target_col],
            "identifiers": identifier_cols,
            "lag": [c for c in cols if c.startswith("lag_")],
            "rolling": [c for c in cols if c.startswith("rolling_")],
            "calendar": [c for c in cols if c in calendar_cols],
            "fourier": [c for c in cols if c.startswith("sin_") or c.startswith("cos_")],
            "quality_flags": [c for c in cols if c in quality_cols],
            "other": [
                c
                for c in cols
                if c not in identifier_cols + [self.target_col]
                and not any(c.startswith(prefix) for prefix in ["lag_", "rolling_", "sin_", "cos_"])
                and c not in calendar_cols + quality_cols
            ],
        }


if __name__ == "__main__":
    from src.utils.logger import setup_logging

    setup_logging()

    with open("config.yaml", "r", encoding="utf-8") as f:
        config = yaml.safe_load(f)

    processed_path = Path(config["data"]["processed_path"])
    ts_file = processed_path / "timeseries.parquet"

    if ts_file.exists():
        factory = FeatureFactory()
        output_file = Path(config["data"]["features_path"]) / "features.parquet"
        factory.generate_features_from_parquet(ts_file, output_file)

        validation_sample = factory.load_validation_sample(output_file)
        print(f"\nFeature sample shape: {validation_sample.shape}")
        print(f"\nColumns: {validation_sample.columns}")
    else:
        print(f"Time series file not found: {ts_file}")
