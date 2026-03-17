"""Data layer package for multi-domain event ingestion and processing."""

from .aggregator import TimeSeriesAggregator
from .catalog import DuckDBCatalog
from .downloader import NYCTaxiDownloader, PatternDownloader

__all__ = ["PatternDownloader", "NYCTaxiDownloader", "DuckDBCatalog", "TimeSeriesAggregator"]
