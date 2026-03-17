"""Unit tests for the configurable pattern downloader."""

from __future__ import annotations

from unittest.mock import patch

import pytest

from src.data.downloader import PatternDownloader


@pytest.mark.unit
class TestPatternDownloader:
    """Test suite for PatternDownloader."""

    def test_init(self, sample_config):
        """Test downloader initialization."""
        downloader = PatternDownloader(str(sample_config))

        assert downloader.raw_path.exists()
        assert downloader.download_config is not None
        assert downloader.download_config["max_retries"] == 2

    def test_get_file_url(self, sample_config):
        """Test URL generation for file download."""
        downloader = PatternDownloader(str(sample_config))

        url = downloader.get_file_url(year=2023, month=1)

        assert "2023-01" in url
        assert url.endswith(".parquet")
        assert "service_events" in url

    def test_get_local_path(self, sample_config):
        """Test local path generation."""
        downloader = PatternDownloader(str(sample_config))

        path = downloader.get_local_path(year=2023, month=1)

        assert "2023" in str(path)
        assert "01" in str(path)
        assert path.name == "service_events_2023-01.parquet"

    @patch("src.data.downloader.requests.get")
    def test_download_file_success(self, mock_get, sample_config, mock_response):
        """Test successful file download."""
        mock_get.return_value = mock_response()

        downloader = PatternDownloader(str(sample_config))
        success, path = downloader.download_file(2023, 1, force=True)

        assert success is True
        assert path.exists()
        assert path.stat().st_size > 0

    @patch("src.data.downloader.requests.get")
    def test_download_file_retry_on_failure(self, mock_get, sample_config, mock_response):
        """Test retry logic on download failure."""
        mock_get.side_effect = [Exception("Network error"), mock_response()]

        downloader = PatternDownloader(str(sample_config))
        success, _ = downloader.download_file(2023, 1, force=True)

        assert success is True
        assert mock_get.call_count == 2

    @patch("src.data.downloader.requests.get")
    def test_download_file_max_retries_exceeded(self, mock_get, sample_config):
        """Test failure after max retries."""
        mock_get.side_effect = Exception("Network error")

        downloader = PatternDownloader(str(sample_config))
        success, _ = downloader.download_file(2023, 1, force=True)

        assert success is False
        assert mock_get.call_count == downloader.download_config["max_retries"]

    def test_download_file_skip_existing(self, sample_config, sample_event_data):
        """Test skipping download if file already exists."""
        downloader = PatternDownloader(str(sample_config))
        path = downloader.get_local_path(year=2023, month=1)
        path.parent.mkdir(parents=True, exist_ok=True)
        sample_event_data.write_parquet(path)

        success, returned_path = downloader.download_file(2023, 1, force=False)

        assert success is True
        assert returned_path == path

    @patch("src.data.downloader.requests.get")
    def test_download_range(self, mock_get, sample_config, mock_response):
        """Test downloading multiple files."""
        mock_get.return_value = mock_response()

        downloader = PatternDownloader(str(sample_config))
        results = downloader.download_range(years=[2023], months=[1, 2], force=True)

        assert results["total"] == 2
        assert results["successful"] >= 0
        assert len(results["files"]) == 2

    def test_download_range_with_generic_parameters(self, sample_config):
        """Test generic parameter grid generation."""
        downloader = PatternDownloader(str(sample_config))

        grid = list(downloader._build_parameter_grid({"year": [2023], "month": [1, 2]}))

        assert grid == [
            {"year": 2023, "month": 1},
            {"year": 2023, "month": 2},
        ]

    def test_list_downloaded_files(self, sample_config, sample_event_data):
        """Test listing downloaded parquet files."""
        downloader = PatternDownloader(str(sample_config))

        for month in [1, 2]:
            path = downloader.get_local_path(year=2023, month=month)
            path.parent.mkdir(parents=True, exist_ok=True)
            sample_event_data.write_parquet(path)

        files = downloader.list_downloaded_files()

        assert len(files) >= 2
        assert all(f.suffix == ".parquet" for f in files)
