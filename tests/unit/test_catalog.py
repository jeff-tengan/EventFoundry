"""Unit tests for DuckDB Catalog."""

from __future__ import annotations

import pytest

from src.data.catalog import DuckDBCatalog


@pytest.mark.unit
class TestDuckDBCatalog:
    """Test suite for DuckDB catalog manager."""

    def test_init(self, sample_config):
        """Test catalog initialization."""
        catalog = DuckDBCatalog(str(sample_config))

        assert catalog.catalog_path.exists()
        assert catalog.conn is not None

        result = catalog.conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_name='parquet_catalog'"
        ).fetchone()

        assert result is not None
        catalog.close()

    def test_register_parquet_files(self, sample_config, sample_event_data, test_data_dir):
        """Test registering parquet files in catalog."""
        catalog = DuckDBCatalog(str(sample_config))

        test_file = test_data_dir / "raw" / "2023" / "01" / "test.parquet"
        test_file.parent.mkdir(parents=True, exist_ok=True)
        sample_event_data.write_parquet(test_file)

        catalog.register_parquet_files([test_file])

        result = catalog.conn.execute("SELECT COUNT(*) FROM parquet_catalog").fetchone()
        assert result[0] >= 1

        result = catalog.conn.execute(
            "SELECT year, month, row_count FROM parquet_catalog WHERE file_path = ?",
            (str(test_file),),
        ).fetchone()

        if result:
            assert result[0] == 2023
            assert result[1] == 1
            assert result[2] == len(sample_event_data)

        catalog.close()

    def test_validate_schema(self, sample_config, sample_event_data, test_data_dir):
        """Test schema validation."""
        catalog = DuckDBCatalog(str(sample_config))

        test_file = test_data_dir / "test_schema.parquet"
        sample_event_data.write_parquet(test_file)

        validation = catalog.validate_schema(test_file)

        assert validation["valid"] is True
        assert validation["missing_columns"] == []
        assert "extra_columns" in validation

        catalog.close()

    def test_get_data_quality_report(self, sample_config, sample_event_data, test_data_dir):
        """Test data quality report generation."""
        catalog = DuckDBCatalog(str(sample_config))

        for month in [1, 2]:
            test_file = test_data_dir / "raw" / "2023" / f"{month:02d}" / "test.parquet"
            test_file.parent.mkdir(parents=True, exist_ok=True)
            sample_event_data.write_parquet(test_file)

        catalog.register_parquet_files()

        report = catalog.get_data_quality_report()

        assert "overall" in report
        assert "by_year" in report
        assert report["overall"]["file_count"] >= 2
        assert report["overall"]["total_rows"] > 0
        assert report["overall"]["total_size_mb"] > 0
        assert report["overall"]["entity_column"] == "service_area_id"

        catalog.close()

    def test_query(self, sample_config):
        """Test SQL query execution."""
        catalog = DuckDBCatalog(str(sample_config))

        max_id = catalog.conn.execute(
            "SELECT COALESCE(MAX(file_id), 0) FROM parquet_catalog"
        ).fetchone()[0]

        catalog.conn.execute(
            f"""
            INSERT INTO parquet_catalog
            (file_id, file_path, year, month, file_size_mb, row_count, min_datetime, max_datetime)
            VALUES ({max_id + 1}, '/test_query.parquet', 2023, 1, 10.5, 1000, '2023-01-01', '2023-01-31')
            """
        )

        result = catalog.query("SELECT COUNT(*) FROM parquet_catalog", fetch_all=False)
        assert result[0] >= 1

        catalog.close()

    def test_incremental_update(self, sample_config, sample_event_data, test_data_dir):
        """Test that re-registering updates existing entries."""
        catalog = DuckDBCatalog(str(sample_config))

        test_file = test_data_dir / "raw" / "2023" / "01" / "test.parquet"
        test_file.parent.mkdir(parents=True, exist_ok=True)
        sample_event_data.write_parquet(test_file)

        catalog.register_parquet_files([test_file])

        sample_event_data.head(500).write_parquet(test_file)
        catalog.register_parquet_files([test_file])

        result = catalog.conn.execute(
            "SELECT COUNT(*) FROM parquet_catalog WHERE file_path = ?",
            (str(test_file),),
        ).fetchone()

        assert result[0] == 1
        catalog.close()
