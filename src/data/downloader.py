"""Configurable HTTP downloader for parameterized parquet sources."""

from __future__ import annotations

from itertools import product
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple
import time

import requests
from loguru import logger
from tqdm import tqdm
import yaml


class PatternDownloader:
    """Download parquet files from a configurable HTTP source."""

    def __init__(self, config_path: str = "config.yaml"):
        """Initialize downloader with configuration."""
        with open(config_path, "r", encoding="utf-8") as f:
            self.config = yaml.safe_load(f)

        self.data_config = self.config["data"]
        self.source_config = self.data_config.get("source", {})
        self.download_config = self.source_config.get("download", self.data_config.get("download", {}))
        self.raw_path = Path(self.data_config["raw_data_path"])
        self.raw_path.mkdir(parents=True, exist_ok=True)

        self.base_url = self.download_config.get("base_url", "")
        self.filename_template = self.download_config.get(
            "filename_template",
            "dataset_{year}-{month:02d}.parquet",
        )
        self.local_path_template = self.download_config.get(
            "local_path_template",
            "{year}/{month:02d}/{filename}",
        )
        self.default_parameters = self.download_config.get("parameters", {})

        logger.info(f"Downloader initialized. Target path: {self.raw_path}")

    @staticmethod
    def _normalize_parameter_values(value) -> List[object]:
        """Return parameter values as a list for grid expansion."""
        if value is None:
            return []
        if isinstance(value, list):
            return value
        if isinstance(value, tuple):
            return list(value)
        return [value]

    def _build_parameter_grid(
        self,
        parameter_overrides: Optional[Dict[str, List[object]]] = None,
    ) -> Iterable[Dict[str, object]]:
        """Yield every parameter combination configured for the source."""
        parameter_overrides = parameter_overrides or {}

        merged_parameters: Dict[str, List[object]] = {}
        all_names = list(dict.fromkeys(
            list(self.default_parameters.keys()) + list(parameter_overrides.keys())
        ))

        for name in all_names:
            raw_value = parameter_overrides.get(name, self.default_parameters.get(name))
            values = self._normalize_parameter_values(raw_value)
            if not values:
                raise ValueError(f"No values configured for download parameter '{name}'")
            merged_parameters[name] = values

        if not merged_parameters:
            raise ValueError(
                "No download parameters configured. "
                "Set data.source.download.parameters in config.yaml."
            )

        parameter_names = list(merged_parameters.keys())
        for combo in product(*(merged_parameters[name] for name in parameter_names)):
            yield dict(zip(parameter_names, combo))

    def _build_context(self, parameters: Dict[str, object]) -> Dict[str, object]:
        """Return template context with common aliases for legacy callers."""
        context = dict(parameters)

        if "year" not in context and "years" in context:
            context["year"] = context["years"]
        if "month" not in context and "months" in context:
            context["month"] = context["months"]

        context["filename"] = self.filename_template.format(**context)
        return context

    def get_file_url(self, **parameters) -> str:
        """Construct the remote URL for a parameter combination."""
        context = self._build_context(parameters)
        filename = context["filename"]
        if not self.base_url:
            raise ValueError("Download base_url is not configured.")
        return f"{self.base_url.rstrip('/')}/{filename}"

    def get_local_path(self, **parameters) -> Path:
        """Construct the local path for a parameter combination."""
        context = self._build_context(parameters)
        relative_path = self.local_path_template.format(**context)
        file_path = self.raw_path / relative_path
        file_path.parent.mkdir(parents=True, exist_ok=True)
        return file_path

    def download_file(
        self,
        year: Optional[int] = None,
        month: Optional[int] = None,
        force: bool = False,
        **parameters,
    ) -> Tuple[bool, Path]:
        """
        Download one parquet file.

        Legacy callers can continue to pass ``year`` and ``month`` positionally.
        """
        if year is not None:
            parameters["year"] = year
        if month is not None:
            parameters["month"] = month

        url = self.get_file_url(**parameters)
        local_path = self.get_local_path(**parameters)

        if local_path.exists() and not force:
            file_size_mb = local_path.stat().st_size / 1024**2
            logger.info(f"File already exists: {local_path.name} ({file_size_mb:.2f} MB)")
            return True, local_path

        max_retries = self.download_config.get("max_retries", 3)
        timeout = self.download_config.get("timeout_seconds", 300)

        label_parts = [f"{key}={value}" for key, value in sorted(parameters.items())]
        label = ", ".join(label_parts) if label_parts else local_path.name

        for attempt in range(1, max_retries + 1):
            try:
                logger.info(f"Downloading {label} (attempt {attempt}/{max_retries})...")
                response = requests.get(url, stream=True, timeout=timeout)
                response.raise_for_status()

                total_size = int(response.headers.get("content-length", 0))

                with open(local_path, "wb") as f:
                    with tqdm(
                        total=total_size,
                        unit="B",
                        unit_scale=True,
                        desc=local_path.name,
                    ) as pbar:
                        for chunk in response.iter_content(chunk_size=8192):
                            if chunk:
                                f.write(chunk)
                                pbar.update(len(chunk))

                if local_path.exists() and local_path.stat().st_size > 0:
                    file_size_mb = local_path.stat().st_size / 1024**2
                    logger.success(f"Downloaded: {local_path.name} ({file_size_mb:.2f} MB)")
                    return True, local_path

                raise ValueError("Downloaded file is empty or missing")

            except Exception as exc:
                logger.warning(f"Download attempt {attempt} failed for {label}: {exc}")
                if attempt < max_retries:
                    wait_time = 2 ** attempt
                    logger.info(f"Retrying in {wait_time} seconds...")
                    time.sleep(wait_time)
                else:
                    logger.error(f"Failed to download {label} after {max_retries} attempts")
                    return False, local_path

        return False, local_path

    def download_range(
        self,
        years: Optional[List[int]] = None,
        months: Optional[List[int]] = None,
        force: bool = False,
        parameter_overrides: Optional[Dict[str, List[object]]] = None,
    ) -> dict:
        """Download a full parameter grid from the configured source."""
        overrides = dict(parameter_overrides or {})
        if years is not None:
            overrides["year"] = years
        if months is not None:
            overrides["month"] = months

        logger.info(f"Starting download with overrides={overrides or 'defaults'}")

        results = {
            "total": 0,
            "successful": 0,
            "failed": 0,
            "skipped": 0,
            "files": [],
        }

        for parameters in self._build_parameter_grid(overrides):
            results["total"] += 1

            local_path = self.get_local_path(**parameters)
            if local_path.exists() and not force:
                results["skipped"] += 1
                results["files"].append({
                    "parameters": parameters,
                    "status": "skipped",
                    "path": str(local_path),
                })
                continue

            success, path = self.download_file(force=force, **parameters)
            if success:
                results["successful"] += 1
                status = "success"
            else:
                results["failed"] += 1
                status = "failed"

            results["files"].append({
                "parameters": parameters,
                "status": status,
                "path": str(path) if success else None,
            })

        logger.info(
            f"Download complete: {results['successful']} successful, "
            f"{results['failed']} failed, {results['skipped']} skipped"
        )
        return results

    def list_downloaded_files(self) -> List[Path]:
        """Return every parquet file already stored locally."""
        parquet_files = sorted(self.raw_path.rglob("*.parquet"))
        logger.info(f"Found {len(parquet_files)} downloaded files")
        return parquet_files


# Backward-compatible alias for the original project name.
NYCTaxiDownloader = PatternDownloader


if __name__ == "__main__":
    from src.utils.logger import setup_logging

    setup_logging()
    downloader = PatternDownloader()
    files = downloader.list_downloaded_files()
    print(f"Found {len(files)} local parquet file(s)")
