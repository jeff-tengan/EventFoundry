"""Time series aggregator for converting event logs into regularized series."""

from __future__ import annotations

import duckdb
import shutil
from pathlib import Path
from typing import Dict, List, Optional

from loguru import logger
import yaml

from src.utils.benchmark import Benchmark
from src.utils.memory_guard import memory_guard


class TimeSeriesAggregator:
    """Aggregate event logs into a canonical time-series dataset."""

    def __init__(self, config_path: str = "config.yaml"):
        """Initialize aggregator with configuration."""
        with open(config_path, "r", encoding="utf-8") as f:
            self.config = yaml.safe_load(f)

        self.data_config = self.config["data"]
        self.schema_config = self.config.get("schema", {})
        self.ts_config = self.config["timeseries"]
        self.performance_config = self.config.get("performance", {})

        self.catalog_db = Path(self.data_config["catalog_db"])
        self.processed_path = Path(self.data_config["processed_path"])
        self.processed_path.mkdir(parents=True, exist_ok=True)

        self.source_timestamp_col = self.schema_config.get(
            "timestamp_column",
            self.ts_config.get("timestamp_column", "event_time"),
        )
        self.source_entity_col = self.schema_config.get(
            "entity_column",
            self.ts_config.get("location_column", "entity_id"),
        )
        self.entity_col = self.ts_config.get("entity_key", "entity_id")
        self.time_col = self.ts_config.get("time_key", "event_time")
        self.target_col = self.ts_config.get("target_column", "event_count")
        self.aggregations = self._resolve_aggregations()
        self.derived_time_parts = self.ts_config.get(
            "derived_time_parts",
            ["year", "month", "day", "hour_of_day"],
        )

        self.row_group_size = self.performance_config.get("duckdb_row_group_size", 100_000)
        self.duckdb_memory_limit = self.performance_config.get("duckdb_memory_limit", "2GB")
        self.duckdb_threads = self.performance_config.get("duckdb_threads")
        self.duckdb_temp_directory = Path(
            self.performance_config.get("duckdb_temp_directory", "data/temp")
        )
        self.duckdb_temp_directory.mkdir(parents=True, exist_ok=True)

        logger.info("TimeSeriesAggregator initialized")

    def _resolve_aggregations(self) -> List[Dict[str, object]]:
        """Return configured aggregations with a backwards-compatible fallback."""
        configured_aggregations = self.ts_config.get("aggregations")
        if configured_aggregations:
            return configured_aggregations

        return [
            {
                "name": self.target_col,
                "aggregation": "count",
                "fill_value": self.ts_config.get("fill_value", 0),
            },
            {
                "name": "avg_trip_distance",
                "aggregation": "avg",
                "source_column": "trip_distance",
                "fill_value": 0.0,
            },
            {
                "name": "avg_total_amount",
                "aggregation": "avg",
                "source_column": "total_amount",
                "fill_value": 0.0,
            },
        ]

    @staticmethod
    def _quote_path(path: Path) -> str:
        """Escape filesystem paths for DuckDB SQL literals."""
        return str(path).replace("\\", "/").replace("'", "''")

    @staticmethod
    def _quote_identifier(identifier: str) -> str:
        """Escape SQL identifiers for DuckDB."""
        return '"' + identifier.replace('"', '""') + '"'

    def _configure_duckdb(self, conn: duckdb.DuckDBPyConnection):
        """Apply DuckDB settings tuned for modest hardware."""
        if self.duckdb_threads:
            conn.execute(f"SET threads TO {self.duckdb_threads}")
        conn.execute(f"SET memory_limit = '{self.duckdb_memory_limit}'")
        conn.execute(f"SET temp_directory = '{self.duckdb_temp_directory.as_posix()}'")

    def _build_parquet_source(self, file_paths: List[str]) -> str:
        """Build a DuckDB list literal with the parquet files to scan."""
        quoted_files = []
        for file_path in file_paths:
            escaped = str(file_path).replace("\\", "/").replace("'", "''")
            quoted_files.append(f"'{escaped}'")
        return f"[{', '.join(quoted_files)}]"

    def _build_metric_expression(self, metric: Dict[str, object]) -> str:
        """Translate an aggregation spec into SQL."""
        metric_name = metric["name"]
        aggregation = str(metric["aggregation"]).lower()
        source_column = metric.get("source_column")
        expression = metric.get("expression")

        if expression:
            metric_sql = expression
        elif aggregation == "count":
            metric_sql = "COUNT(*)"
        elif aggregation == "count_distinct":
            metric_sql = f"COUNT(DISTINCT {self._quote_identifier(source_column)})"
        elif aggregation == "approx_distinct":
            metric_sql = f"APPROX_COUNT_DISTINCT({self._quote_identifier(source_column)})"
        elif aggregation in {"avg", "sum", "min", "max"}:
            metric_sql = f"{aggregation.upper()}({self._quote_identifier(source_column)})"
        else:
            raise ValueError(
                f"Unsupported aggregation '{aggregation}' for metric '{metric_name}'"
            )

        return f"{metric_sql} AS {self._quote_identifier(metric_name)}"

    def _build_derived_time_select(self, time_reference: str) -> str:
        """Return configured date-part expressions."""
        expressions = []

        if "year" in self.derived_time_parts:
            expressions.append(
                f"EXTRACT(YEAR FROM {time_reference}) AS {self._quote_identifier('year')}"
            )
        if "month" in self.derived_time_parts:
            expressions.append(
                f"EXTRACT(MONTH FROM {time_reference}) AS {self._quote_identifier('month')}"
            )
        if "day" in self.derived_time_parts:
            expressions.append(
                f"EXTRACT(DAY FROM {time_reference}) AS {self._quote_identifier('day')}"
            )
        if "hour_of_day" in self.derived_time_parts:
            expressions.append(
                f"EXTRACT(HOUR FROM {time_reference}) AS {self._quote_identifier('hour_of_day')}"
            )

        return ",\n                ".join(expressions)

    def _build_aggregation_query(self, file_paths: List[str]) -> str:
        """Generate the full aggregation SQL executed directly by DuckDB."""
        fill_missing = self.ts_config.get("fill_missing", False)
        min_timestamp = self.ts_config.get("min_timestamp")
        parquet_source = self._build_parquet_source(file_paths)
        timestamp_col = self._quote_identifier(self.source_timestamp_col)
        entity_col = self._quote_identifier(self.source_entity_col)
        entity_alias = self._quote_identifier(self.entity_col)
        time_alias = self._quote_identifier(self.time_col)
        metric_select = ",\n                    ".join(
            self._build_metric_expression(metric) for metric in self.aggregations
        )
        select_metrics = ",\n                ".join(
            self._quote_identifier(metric["name"]) for metric in self.aggregations
        )
        derived_time_select = self._build_derived_time_select(time_alias)

        where_clauses = [
            f"{entity_col} IS NOT NULL",
            f"{timestamp_col} IS NOT NULL",
        ]
        if min_timestamp:
            where_clauses.append(f"{timestamp_col} >= TIMESTAMP '{min_timestamp}'")

        aggregated_cte = f"""
            WITH aggregated AS (
                SELECT
                    {entity_col} AS {entity_alias},
                    DATE_TRUNC('hour', {timestamp_col}) AS {time_alias},
                    {metric_select}
                FROM read_parquet({parquet_source})
                WHERE {" AND ".join(where_clauses)}
                GROUP BY 1, 2
            )
        """

        if fill_missing:
            fill_expressions = []
            for metric in self.aggregations:
                fill_value = metric.get(
                    "fill_value",
                    self.ts_config.get("fill_value", 0),
                )
                fill_expressions.append(
                    f"COALESCE(a.{self._quote_identifier(metric['name'])}, {fill_value}) "
                    f"AS {self._quote_identifier(metric['name'])}"
                )

            select_list = ",\n                ".join(fill_expressions)
            derived_grid_select = self._build_derived_time_select(f"g.{time_alias}")
            derived_suffix = (
                ",\n                " + derived_grid_select if derived_grid_select else ""
            )

            return aggregated_cte + f"""
                , bounds AS (
                    SELECT MIN({time_alias}) AS min_time, MAX({time_alias}) AS max_time
                    FROM aggregated
                )
                , periods AS (
                    SELECT generated_time AS {time_alias}
                    FROM bounds,
                    GENERATE_SERIES(min_time, max_time, INTERVAL 1 HOUR) AS series(generated_time)
                )
                , entities AS (
                    SELECT DISTINCT {entity_alias} FROM aggregated
                )
                , grid AS (
                    SELECT e.{entity_alias}, p.{time_alias}
                    FROM entities e
                    CROSS JOIN periods p
                )
                SELECT
                    g.{entity_alias},
                    g.{time_alias},
                    {select_list}{derived_suffix}
                FROM grid g
                LEFT JOIN aggregated a
                    ON a.{entity_alias} = g.{entity_alias}
                    AND a.{time_alias} = g.{time_alias}
                ORDER BY g.{entity_alias}, g.{time_alias}
            """

        derived_suffix = ",\n                " + derived_time_select if derived_time_select else ""
        return aggregated_cte + f"""
            SELECT
                {entity_alias},
                {time_alias},
                {select_metrics}{derived_suffix}
            FROM aggregated
            ORDER BY {entity_alias}, {time_alias}
        """

    def _write_query_to_parquet(
        self,
        conn: duckdb.DuckDBPyConnection,
        query: str,
        output_path: Path,
    ):
        """Execute the aggregation query and stream results directly to parquet."""
        if output_path.exists():
            if output_path.is_dir():
                shutil.rmtree(output_path)
            else:
                output_path.unlink()

        output_path.parent.mkdir(parents=True, exist_ok=True)
        quoted_path = self._quote_path(output_path)
        conn.execute(f"""
            COPY (
                {query}
            ) TO '{quoted_path}'
            (
                FORMAT PARQUET,
                COMPRESSION 'snappy',
                ROW_GROUP_SIZE {self.row_group_size}
            )
        """)

    @memory_guard(max_memory_gb=4, fallback_to_streaming=True)
    def aggregate_to_hourly(
        self,
        output_path: Optional[Path] = None,
        streaming: bool = False,
    ) -> Path:
        """Aggregate raw event data into a regularized hourly time series."""
        with Benchmark("aggregate_to_hourly", track_memory=True):
            if output_path is None:
                output_path = self.processed_path / "timeseries.parquet"

            output_path = Path(output_path)
            conn = duckdb.connect(str(self.catalog_db))

            try:
                self._configure_duckdb(conn)
                catalog_files = conn.execute(
                    """
                    SELECT file_path FROM parquet_catalog
                    ORDER BY year, month, file_path
                    """
                ).fetchall()

                if not catalog_files:
                    raise ValueError(
                        "No files found in catalog. Run catalog.register_parquet_files() first."
                    )

                file_paths = [row[0] for row in catalog_files]
                logger.info(
                    f"Aggregating {len(file_paths)} parquet files directly in DuckDB "
                    f"({'streaming' if streaming else 'single-pass'} mode)..."
                )

                query = self._build_aggregation_query(file_paths)
                self._write_query_to_parquet(conn, query, output_path)

            finally:
                conn.close()

            logger.success(f"Time series saved to: {output_path}")
            stats = self.get_statistics(output_path)
            logger.info(f"Statistics: {stats['overall']}")
            return output_path

    def get_statistics(self, timeseries_path: Optional[Path] = None) -> dict:
        """Calculate summary statistics from the aggregated time series."""
        if timeseries_path is None:
            timeseries_path = self.processed_path / "timeseries.parquet"

        conn = duckdb.connect()
        entity_col = self._quote_identifier(self.entity_col)
        time_col = self._quote_identifier(self.time_col)
        target_col = self._quote_identifier(self.target_col)

        try:
            self._configure_duckdb(conn)
            quoted_path = self._quote_path(Path(timeseries_path))
            overall = conn.execute(f"""
                SELECT
                    COUNT(*) AS total_records,
                    COUNT(DISTINCT {entity_col}) AS unique_entities,
                    COUNT(DISTINCT {time_col}) AS unique_periods,
                    SUM({target_col}) AS total_target,
                    AVG({target_col}) AS mean_target_per_period,
                    STDDEV_POP({target_col}) AS std_target_per_period,
                    MAX({target_col}) AS max_target_per_period,
                    MIN({target_col}) AS min_target_per_period
                FROM read_parquet('{quoted_path}')
            """).fetchone()

            entity_rows = conn.execute(f"""
                SELECT
                    {entity_col} AS entity_id,
                    SUM({target_col}) AS total_target,
                    AVG({target_col}) AS avg_target_per_period,
                    COUNT(*) AS num_periods
                FROM read_parquet('{quoted_path}')
                GROUP BY {entity_col}
                ORDER BY total_target DESC
                LIMIT 10
            """).fetchall()
        finally:
            conn.close()

        overall_stats = {
            "total_records": overall[0],
            "unique_entities": overall[1],
            "unique_periods": overall[2],
            "total_target": int(overall[3] or 0),
            "mean_target_per_period": float(overall[4] or 0.0),
            "std_target_per_period": float(overall[5] or 0.0),
            "max_target_per_period": float(overall[6] or 0.0),
            "min_target_per_period": float(overall[7] or 0.0),
            "entity_column": self.entity_col,
            "time_column": self.time_col,
            "target_column": self.target_col,
        }

        top_entities = [
            {
                "entity_id": row[0],
                "total_target": float(row[1] or 0.0),
                "avg_target_per_period": float(row[2] or 0.0),
                "num_periods": int(row[3] or 0),
            }
            for row in entity_rows
        ]

        return {
            "overall": overall_stats,
            "top_entities": top_entities,
        }


if __name__ == "__main__":
    from src.utils.logger import setup_logging

    setup_logging()
    aggregator = TimeSeriesAggregator()
    output_path = aggregator.aggregate_to_hourly()
    import json

    print(json.dumps(aggregator.get_statistics(output_path), indent=2))
