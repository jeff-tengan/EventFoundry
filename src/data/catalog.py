"""DuckDB catalog manager for parquet data."""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import duckdb
from loguru import logger
import yaml

from src.utils.cache import SmartCache
from src.utils.connection_pool import DuckDBPool


class DuckDBCatalog:
    """Manage parquet metadata in DuckDB for any event-based domain."""

    def __init__(self, config_path: str = "config.yaml", use_pool: Optional[bool] = None):
        """Initialize catalog and read the configured schema contract."""
        with open(config_path, "r", encoding="utf-8") as f:
            self.config = yaml.safe_load(f)

        self.data_config = self.config["data"]
        self.performance_config = self.config.get("performance", {})
        self.schema_config = self.config.get("schema", {})
        self.ts_config = self.config.get("timeseries", {})

        self.catalog_path = Path(self.data_config["catalog_db"])
        self.raw_path = Path(self.data_config["raw_data_path"])
        self.catalog_path.parent.mkdir(parents=True, exist_ok=True)

        self.timestamp_column = self.schema_config.get(
            "timestamp_column",
            self.ts_config.get("timestamp_column", "event_time"),
        )
        self.entity_column = self.schema_config.get(
            "entity_column",
            self.ts_config.get("location_column", "entity_id"),
        )

        configured_required = self.schema_config.get("required_columns", [])
        self.required_columns = list(dict.fromkeys(
            [self.timestamp_column, self.entity_column] + configured_required
        ))
        self.column_types = self.schema_config.get("column_types", {})

        self.use_pool = (
            self.performance_config.get("use_connection_pool", False)
            if use_pool is None else use_pool
        )
        pool_size = self.performance_config.get("connection_pool_size", 2)
        self.duckdb_memory_limit = self.performance_config.get("duckdb_memory_limit", "2GB")
        self.duckdb_threads = self.performance_config.get("duckdb_threads")
        self.duckdb_temp_directory = Path(
            self.performance_config.get("duckdb_temp_directory", "data/temp")
        )
        self.duckdb_temp_directory.mkdir(parents=True, exist_ok=True)

        if self.use_pool:
            self.pool = DuckDBPool(
                str(self.catalog_path),
                pool_size=pool_size,
                threads=self.duckdb_threads,
                memory_limit=self.duckdb_memory_limit,
                temp_directory=str(self.duckdb_temp_directory),
            )
            self.conn = None
            logger.info(f"DuckDB catalog initialized with connection pool: {self.catalog_path}")
        else:
            self.conn = duckdb.connect(str(self.catalog_path))
            self.pool = None
            self._configure_duckdb(self.conn)
            logger.info(f"DuckDB catalog initialized: {self.catalog_path}")

        self.cache = SmartCache(max_memory_mb=100, ttl_seconds=300)
        self._setup_catalog()

    @contextmanager
    def _connection(self):
        """Yield an active DuckDB connection regardless of pool mode."""
        if self.use_pool:
            with self.pool.get_connection() as conn:
                yield conn
        else:
            yield self.conn

    @staticmethod
    def _quote_path(file_path: Path) -> str:
        """Escape file paths for DuckDB SQL literals."""
        return str(file_path).replace("\\", "/").replace("'", "''")

    @staticmethod
    def _quote_identifier(identifier: str) -> str:
        """Escape SQL identifiers for DuckDB."""
        return '"' + identifier.replace('"', '""') + '"'

    @staticmethod
    def _extract_year_month(file_path: Path) -> Tuple[Optional[int], Optional[int]]:
        """Best-effort extraction of year/month from a partitioned raw layout."""
        year = None
        month = None

        if file_path.parent.name.isdigit():
            month_value = int(file_path.parent.name)
            month = month_value if 1 <= month_value <= 12 else None

        if file_path.parent.parent.name.isdigit():
            year_value = int(file_path.parent.parent.name)
            year = year_value if 1900 <= year_value <= 2100 else None

        return year, month

    def _setup_catalog(self):
        """Create catalog tables if they do not exist."""
        sql = """
            CREATE TABLE IF NOT EXISTS parquet_catalog (
                file_id INTEGER PRIMARY KEY,
                file_path VARCHAR,
                year INTEGER,
                month INTEGER,
                file_size_mb DOUBLE,
                row_count BIGINT,
                min_datetime TIMESTAMP,
                max_datetime TIMESTAMP,
                registered_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """

        with self._connection() as conn:
            conn.execute(sql)

        logger.info("Catalog schema initialized")

    def _configure_duckdb(self, conn: duckdb.DuckDBPyConnection):
        """Apply shared DuckDB settings."""
        if self.duckdb_threads:
            conn.execute(f"SET threads TO {self.duckdb_threads}")
        conn.execute(f"SET memory_limit = '{self.duckdb_memory_limit}'")
        conn.execute(f"SET temp_directory = '{self.duckdb_temp_directory.as_posix()}'")

    def _execute(self, sql: str, parameters: tuple = None, fetch_all: bool = True):
        """Execute SQL using pool or direct connection."""
        with self._connection() as conn:
            result = conn.execute(sql, parameters) if parameters else conn.execute(sql)
            return result.fetchall() if fetch_all else result.fetchone()

    def register_parquet_files(self, parquet_files: List[Path] = None):
        """Register parquet files in the catalog."""
        if parquet_files is None:
            parquet_files = sorted(self.raw_path.rglob("*.parquet"))

        parquet_files = [Path(file_path) for file_path in parquet_files]
        logger.info(f"Registering {len(parquet_files)} parquet files...")

        if not parquet_files:
            logger.warning("No parquet files found to register")
            return

        quoted_timestamp = self._quote_identifier(self.timestamp_column)
        registered_count = 0
        failed_files = []
        metadata_conn = duckdb.connect()

        try:
            self._configure_duckdb(metadata_conn)

            with self._connection() as conn:
                next_file_id = conn.execute(
                    "SELECT COALESCE(MAX(file_id), 0) + 1 FROM parquet_catalog"
                ).fetchone()[0]

                for file_path in parquet_files:
                    try:
                        year, month = self._extract_year_month(file_path)
                        file_size_mb = file_path.stat().st_size / 1024**2
                        quoted_path = self._quote_path(file_path)

                        row_count, min_datetime, max_datetime = metadata_conn.execute(f"""
                            SELECT
                                COUNT(*) AS row_count,
                                MIN({quoted_timestamp}) AS min_datetime,
                                MAX({quoted_timestamp}) AS max_datetime
                            FROM read_parquet('{quoted_path}')
                        """).fetchone()

                        existing = conn.execute(
                            "SELECT file_id FROM parquet_catalog WHERE file_path = ?",
                            (str(file_path),),
                        ).fetchone()

                        if existing:
                            conn.execute(
                                """
                                UPDATE parquet_catalog
                                SET row_count = ?, min_datetime = ?, max_datetime = ?,
                                    file_size_mb = ?, year = ?, month = ?
                                WHERE file_path = ?
                                """,
                                (
                                    row_count,
                                    min_datetime,
                                    max_datetime,
                                    file_size_mb,
                                    year,
                                    month,
                                    str(file_path),
                                ),
                            )
                        else:
                            conn.execute(
                                """
                                INSERT INTO parquet_catalog
                                (file_id, file_path, year, month, file_size_mb, row_count,
                                 min_datetime, max_datetime)
                                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                                """,
                                (
                                    next_file_id,
                                    str(file_path),
                                    year,
                                    month,
                                    file_size_mb,
                                    row_count,
                                    min_datetime,
                                    max_datetime,
                                ),
                            )
                            next_file_id += 1

                        registered_count += 1
                        logger.debug(
                            f"Registered: {file_path.name} ({row_count:,} rows, {file_size_mb:.2f} MB)"
                        )

                    except Exception as exc:
                        failed_files.append((file_path, str(exc)))
                        logger.error(f"Failed to register {file_path.name}: {exc}")

                conn.commit()
        finally:
            metadata_conn.close()

        self.cache.invalidate("data_quality_report")

        if failed_files:
            logger.warning(f"{len(failed_files)} files failed during catalog registration")

        if registered_count == 0:
            raise RuntimeError("No parquet files could be registered in the catalog.")

        logger.success(f"Registered {registered_count} files in catalog")

    def validate_schema(self, file_path: Path) -> Dict[str, Any]:
        """Validate parquet schema against the configured domain contract."""
        try:
            quoted_path = self._quote_path(file_path)
            with self._connection() as conn:
                result = conn.execute(f"""
                    DESCRIBE SELECT * FROM read_parquet('{quoted_path}')
                """).fetchall()

            actual_schema = {row[0]: row[1] for row in result}
            missing_cols = sorted(set(self.required_columns) - set(actual_schema.keys()))
            extra_cols = sorted(set(actual_schema.keys()) - set(self.required_columns))

            type_mismatches = {}
            for column_name, expected_type in self.column_types.items():
                actual_type = actual_schema.get(column_name)
                if actual_type is not None and actual_type != expected_type:
                    type_mismatches[column_name] = {
                        "expected": expected_type,
                        "actual": actual_type,
                    }

            return {
                "valid": len(missing_cols) == 0 and len(type_mismatches) == 0,
                "missing_columns": missing_cols,
                "extra_columns": extra_cols,
                "type_mismatches": type_mismatches,
                "schema_matches": len(type_mismatches) == 0,
            }

        except Exception as exc:
            logger.error(f"Schema validation failed for {file_path.name}: {exc}")
            return {"valid": False, "error": str(exc)}

    def get_data_quality_report(self) -> Dict[str, Any]:
        """Generate a cached metadata report from the catalog."""
        cached_report = self.cache.get("data_quality_report")
        if cached_report is not None:
            logger.debug("Returning cached data quality report")
            return cached_report

        stats = self._execute(
            """
            SELECT
                COUNT(*) AS file_count,
                SUM(row_count) AS total_rows,
                SUM(file_size_mb) AS total_size_mb,
                MIN(min_datetime) AS earliest_datetime,
                MAX(max_datetime) AS latest_datetime
            FROM parquet_catalog
            """,
            fetch_all=False,
        )

        yearly_stats = self._execute(
            """
            SELECT
                year,
                COUNT(*) AS file_count,
                SUM(row_count) AS rows,
                SUM(file_size_mb) AS size_mb
            FROM parquet_catalog
            GROUP BY year
            ORDER BY year
            """
        )

        report = {
            "overall": {
                "file_count": stats[0],
                "total_rows": stats[1],
                "total_size_mb": round(stats[2], 2) if stats[2] else 0,
                "total_size_gb": round(stats[2] / 1024, 2) if stats[2] else 0,
                "earliest_datetime": str(stats[3]) if stats[3] else None,
                "latest_datetime": str(stats[4]) if stats[4] else None,
                "timestamp_column": self.timestamp_column,
                "entity_column": self.entity_column,
            },
            "by_year": [
                {
                    "year": row[0],
                    "file_count": row[1],
                    "rows": row[2],
                    "size_mb": round(row[3], 2),
                }
                for row in yearly_stats
            ],
        }

        self.cache.set("data_quality_report", report)
        return report

    def query(self, sql: str, fetch_all: bool = True):
        """Execute a SQL query against the catalog."""
        return self._execute(sql, fetch_all=fetch_all)

    def __enter__(self):
        """Context manager entry."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.close()
        return False

    def close(self):
        """Close database connection or pool."""
        if self.use_pool and self.pool:
            self.pool.close()
            logger.info("Catalog connection pool closed")
        elif self.conn:
            self.conn.close()
            logger.info("Catalog connection closed")

        if hasattr(self, "cache"):
            self.cache.clear()


if __name__ == "__main__":
    from src.utils.logger import setup_logging

    setup_logging()
    catalog = DuckDBCatalog()
    catalog.register_parquet_files()
    import json

    print(json.dumps(catalog.get_data_quality_report(), indent=2))
    catalog.close()
