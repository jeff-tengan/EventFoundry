# EventFoundry

> Local-first, multi-domain pipeline for transforming raw event logs into forecast-ready time series, with strong emphasis on reproducibility, leakage control, and performance on modest hardware.

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-SQL%20Analytics-F7B500)
![Polars](https://img.shields.io/badge/Polars-DataFrames-0F172A)
![Profile](https://img.shields.io/badge/Profile-Data%20Engineering%20Portfolio-1F7A8C)

EventFoundry is a portfolio project designed to represent how I approach data coordination and data engineering work in practice: turning a business problem into a maintainable pipeline, defining a clear operating contract, and making intentional trade-offs for environments that do not have large-scale infrastructure available.

The repository is no longer tied to a single vertical. The current default profile uses NYC mobility data as a reference domain, but the pipeline itself now works around a canonical contract:

- `entity_id`: the business entity or segment being forecasted
- `event_time`: the timestamp used to regularize the series
- configurable aggregate metrics such as `count`, `avg`, `sum`, `min`, `max`, and distinct counts

That means the same processing pattern can be reused for mobility, retail orders, delivery operations, service desks, call centers, or other event-based datasets with minor configuration changes.

## Why This Project Exists

As a Data Coordinator, I want this repository to communicate more than technical execution. It is meant to show:

- architecture-first thinking instead of notebook-first execution
- concern for reproducibility, validation, and operational clarity
- respect for infrastructure constraints when designing data products
- ability to build a solution that a team could evolve, review, and operate

## What The Pipeline Does

- ingests parquet event files from a configurable HTTP pattern source
- registers file metadata and quality signals in DuckDB
- converts raw events into a regularized hourly time series
- generates lag, rolling, calendar, Fourier, and quality features
- validates leakage risks before downstream modeling
- benchmarks in-memory versus low-memory batch processing

Model training remains intentionally positioned as the next phase. That keeps the repository honest and focused on the strongest implemented layer today: the data product foundation.

## Multi-Domain Design

The project is now structured around configuration instead of domain-specific column names.

### Canonical processing contract

- source schema defines which raw columns represent timestamp and entity
- time series config defines the canonical output keys: `entity_id`, `event_time`, and target metric
- aggregation specs define which measures should be materialized from the raw event stream

### What changed

- the downloader became template-driven instead of TLC-specific
- the catalog validates configurable required columns, not a fixed taxi schema
- aggregation is metric-driven and emits canonical identifiers
- feature generation and leakage checks now use configurable entity/time keys
- the benchmark uses a synthetic operational-events schema to demonstrate real portability

## Architecture

```mermaid
flowchart LR
    A["Raw Event Files"] --> B["DuckDB Catalog"]
    B --> C["Config-Driven Aggregation"]
    C --> D["Canonical Time Series"]
    D --> E["Feature Engineering"]
    E --> F["Leakage Validation"]
    F --> G["Feature-Ready Dataset"]
    G -. next phase .-> H["Model Training / Backtesting"]
```

## Engineering Decisions

### 1. DuckDB-first aggregation

Heavy scans and aggregations are pushed down to DuckDB over parquet, which keeps the pipeline simple and efficient without depending on distributed infrastructure.

### 2. Canonical schema over domain-specific outputs

The pipeline normalizes each domain into `entity_id`, `event_time`, and configurable metrics. That keeps the feature layer reusable and reduces branching in the codebase.

### 3. Low-memory feature batching

Feature generation supports batching by entity. It is slower on moderate workloads, but much safer for constrained machines and larger local datasets.

### 4. Validation as part of the pipeline

Lag and rolling features are validated for temporal correctness, because a forecasting pipeline that leaks future information is worse than no pipeline at all.

### 5. Portfolio-quality ergonomics

The project includes a CLI, tests, benchmark scripts, configuration examples, and clean repository structure so it presents like a maintainable engineering asset rather than a one-off experiment.

## Reference Domain And Reuse

The default [`config.yaml`](./config.yaml) is still configured for NYC TLC Yellow Taxi files because it is a practical reference dataset and a strong business narrative for demand forecasting.

To show the project is not limited to mobility, there is also a non-mobility example in [`examples/service_ops_config.yaml`](./examples/service_ops_config.yaml). That profile models a service-operations event stream with different raw column names and different aggregate metrics.

## Repository Structure

```text
EventFoundry/
|- cli.py
|- config.yaml
|- examples/
|  |- service_ops_config.yaml
|- .benchmarks/
|  |- run_eventfoundry_benchmark.py
|- src/
|  |- data/
|  |  |- downloader.py
|  |  |- catalog.py
|  |  |- aggregator.py
|  |- features/
|  |  |- factory.py
|  |  |- leakage_validator.py
|  |- evaluation/
|  |  |- metrics.py
|  |- utils/
|- tests/
   |- unit/
   |- integration/
```

## Running Locally

### Environment setup

```bash
python -m venv .venv
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
# macOS/Linux: source .venv/bin/activate

pip install -r requirements.txt -r requirements-dev.txt
```

### End-to-end sample run

```bash
python cli.py pipeline --sample --months 1
```

### Low-memory path

```bash
python cli.py aggregate --streaming
python cli.py features --streaming --entity-batch-size 16
```

### Generic download overrides

```bash
python cli.py download --param year=2024 --param month=1,2,3
```

### Tests

```bash
python -m pytest tests -q -o addopts=
```

### Benchmark

```bash
python .benchmarks/run_eventfoundry_benchmark.py --rows 200000 --entities 64 --entity-batch-size 16
```

Benchmark artifacts are written under `.benchmarks/results/`.

## Sample Benchmark

Example local benchmark already executed in this repository:

- `200,000` synthetic events
- `64` entities
- `16` entities per feature batch

| Stage | Time | Memory delta |
| --- | ---: | ---: |
| Catalog registration | `0.091s` | `+5.74 MB` |
| Hourly aggregation | `0.175s` | `+2.65 MB` |
| Features in memory | `0.036s` | `+26.89 MB` |
| Features in batches | `0.265s` | `-4.37 MB` |

Interpretation:

- the in-memory path is faster on moderate workloads
- the batched path is slower but substantially safer under memory pressure
- both paths preserve equivalent output shape

## Portfolio Positioning

This project is intended to communicate a very specific profile:

- someone who thinks in terms of data products, not isolated scripts
- someone who cares about trade-offs, maintainability, and trust
- someone who can translate an analytical use case into an engineering artifact with operational discipline

For a personal portfolio, that is the point of EventFoundry: not to claim a finished forecasting platform, but to show a professional-quality foundation, clear decision-making, and a reusable processing pattern that can travel across domains.
