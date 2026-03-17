"""Command-line interface for the EventFoundry pipeline."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Dict, List

import click
from loguru import logger
import polars as pl
import yaml

from src.data.aggregator import TimeSeriesAggregator
from src.data.catalog import DuckDBCatalog
from src.data.downloader import PatternDownloader
from src.features.factory import FeatureFactory
from src.features.leakage_validator import LeakageValidator
from src.utils.benchmark import Benchmark, get_system_info
from src.utils.logger import setup_logging


def load_config(config_path: str) -> dict:
    """Load YAML configuration from disk."""
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def parse_param_overrides(values: List[str]) -> Dict[str, List[object]]:
    """Parse repeated key=value1,value2 options from the CLI."""
    overrides: Dict[str, List[object]] = {}
    for value in values:
        if "=" not in value:
            raise click.BadParameter(
                f"Invalid --param '{value}'. Use the format key=value1,value2"
            )

        key, raw_values = value.split("=", 1)
        parsed_values = []
        for item in raw_values.split(","):
            item = item.strip()
            if not item:
                continue
            if item.isdigit():
                parsed_values.append(int(item))
            else:
                parsed_values.append(item)

        if not parsed_values:
            raise click.BadParameter(f"Parameter '{key}' has no values.")
        overrides[key.strip()] = parsed_values

    return overrides


@click.group()
@click.option("--config", default="config.yaml", help="Path to configuration file")
@click.pass_context
def cli(ctx, config):
    """Multi-domain event-to-timeseries pipeline."""
    ctx.ensure_object(dict)
    ctx.obj["config_path"] = config
    ctx.obj["config"] = load_config(config)
    setup_logging(config)
    logger.info("Pipeline CLI initialized")


@cli.command()
@click.option("--years", help="Comma-separated list of years (legacy convenience option)")
@click.option("--months", help="Comma-separated list of months (legacy convenience option)")
@click.option(
    "--param",
    "params",
    multiple=True,
    help="Generic parameter override in the format key=value1,value2",
)
@click.option("--force", is_flag=True, help="Force re-download existing files")
@click.pass_context
def download(ctx, years, months, params, force):
    """Download parquet files from the configured source."""
    logger.info("Starting data download...")
    downloader = PatternDownloader(ctx.obj["config_path"])

    years_list = [int(y) for y in years.split(",")] if years else None
    months_list = [int(m) for m in months.split(",")] if months else None
    param_overrides = parse_param_overrides(list(params))

    results = downloader.download_range(
        years=years_list,
        months=months_list,
        force=force,
        parameter_overrides=param_overrides or None,
    )

    logger.info(f"Download summary: {json.dumps(results, indent=2)}")
    logger.success("Download complete!")


@cli.command()
@click.pass_context
def catalog(ctx):
    """Register parquet files in the DuckDB catalog."""
    logger.info("Building data catalog...")
    catalog_db = DuckDBCatalog(ctx.obj["config_path"])
    catalog_db.register_parquet_files()

    report = catalog_db.get_data_quality_report()
    logger.info(f"Catalog report:\n{json.dumps(report, indent=2)}")

    catalog_db.close()
    logger.success("Catalog complete!")


@cli.command()
@click.option("--output", help="Output path for time series file")
@click.option("--streaming/--no-streaming", default=None, help="Use low-memory aggregation mode")
@click.pass_context
def aggregate(ctx, output, streaming):
    """Aggregate events into an hourly time series."""
    logger.info("Starting time series aggregation...")

    config = ctx.obj["config"]
    if streaming is None:
        streaming = config.get("performance", {}).get("low_memory_mode", True)

    aggregator = TimeSeriesAggregator(ctx.obj["config_path"])
    output_path = Path(output) if output else None
    result_path = aggregator.aggregate_to_hourly(output_path, streaming=streaming)

    stats = aggregator.get_statistics(result_path)
    logger.info(f"Time series statistics:\n{json.dumps(stats, indent=2)}")
    logger.success("Aggregation complete!")


@cli.command()
@click.option("--input", help="Input time series file")
@click.option("--output", help="Output features file")
@click.option("--streaming/--no-streaming", default=None, help="Generate features in low-memory batches")
@click.option(
    "--entity-batch-size",
    "--zone-batch-size",
    "entity_batch_size",
    type=int,
    help="Number of entities per batch in low-memory mode",
)
@click.pass_context
def features(ctx, input, output, streaming, entity_batch_size):
    """Generate features from time series data."""
    logger.info("Generating features...")

    config = ctx.obj["config"]
    performance_config = config.get("performance", {})
    timeseries_config = config.get("timeseries", {})

    if streaming is None:
        streaming = performance_config.get("low_memory_mode", True)

    entity_batch_size = entity_batch_size or performance_config.get(
        "entity_batch_size",
        performance_config.get("zone_batch_size", 32),
    )

    if input:
        input_path = Path(input)
    else:
        input_path = Path(config["data"]["processed_path"]) / "timeseries.parquet"

    if output:
        output_path = Path(output)
    else:
        output_path = Path(config["data"]["features_path"]) / "features.parquet"

    factory = FeatureFactory(ctx.obj["config_path"])

    logger.info(
        f"Generating features from: {input_path} "
        f"({'low-memory batches' if streaming else 'single in-memory pass'})"
    )

    if streaming:
        factory.generate_features_from_parquet(
            input_path,
            output_path,
            entity_batch_size=entity_batch_size,
            streaming=True,
        )
        validation_df = factory.load_validation_sample(
            output_path,
            max_entities=performance_config.get(
                "validation_sample_entities",
                performance_config.get("validation_sample_zones", 5),
            ),
        )
    else:
        logger.info(f"Loading time series from: {input_path}")
        df = pl.read_parquet(input_path)
        validation_df = factory.generate_all_features(df)
        factory.save_features(validation_df, output_path)

    logger.info("Running anti-leakage validation...")
    validator = LeakageValidator(
        target_col=timeseries_config.get("target_column", "event_count"),
        entity_col=timeseries_config.get("entity_key", "entity_id"),
        time_col=timeseries_config.get("time_key", "event_time"),
    )

    feature_list = factory.get_feature_list(validation_df)
    validation_results = validator.run_all_validations(
        validation_df,
        lag_cols=feature_list.get("lag", []),
        rolling_cols=feature_list.get("rolling", []),
    )

    report_path = Path(config["output"]["reports_path"]) / "leakage_validation.md"
    validator.generate_report(report_path)

    logger.success(
        f"Feature generation complete! Validation: {validation_results['all_validations_passed']}"
    )


@cli.command()
@click.option("--sample", is_flag=True, help="Run pipeline on sample data")
@click.option("--months", type=int, default=3, help="Number of months to download in sample mode")
@click.pass_context
def pipeline(ctx, sample, months):
    """Run the full pipeline from download to features."""
    logger.info("Starting full pipeline...")

    with Benchmark("full_pipeline", track_memory=True, track_disk=True):
        sys_info = get_system_info()
        logger.info(f"System info: {json.dumps(sys_info, indent=2)}")

        if sample:
            logger.info(f"Running in sample mode: downloading {months} month(s)")
            downloader = PatternDownloader(ctx.obj["config_path"])
            downloader.download_range(years=[2023], months=list(range(1, months + 1)))
        else:
            ctx.invoke(download)

        ctx.invoke(catalog)
        ctx.invoke(aggregate)
        ctx.invoke(features)

        logger.success("Full pipeline complete!")


@cli.command()
def info():
    """Display system and environment information."""
    sys_info = get_system_info()

    click.echo("\n=== System Information ===")
    click.echo(f"CPU Cores: {sys_info['cpu_count']}")
    click.echo(f"CPU Usage: {sys_info['cpu_percent']}%")
    click.echo(f"Memory Total: {sys_info['memory_total_gb']} GB")
    click.echo(f"Memory Available: {sys_info['memory_available_gb']} GB")
    click.echo(f"Memory Usage: {sys_info['memory_percent']}%")
    click.echo(f"Disk Total: {sys_info['disk_total_gb']} GB")
    click.echo(f"Disk Used: {sys_info['disk_used_gb']} GB")
    click.echo(f"Disk Usage: {sys_info['disk_percent']}%\n")


if __name__ == "__main__":
    cli(obj={})
