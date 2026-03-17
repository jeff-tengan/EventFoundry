# TaxiFlow - Local-First Demand Forecasting System

**Status**: ✅ Core implementation complete - Ready for data download and testing

## Summary

Built a production-grade, local-first event-based demand forecasting pipeline for NYC Yellow Taxi data with:

- **Modular architecture** with clear layer separation (data, features, models, evaluation)
- **DuckDB-based catalog** for efficient Parquet processing
- **Polars feature engineering** with comprehensive anti-leakage validation
- **CLI interface** for reproducible execution
- **Performance monitoring** for computational efficiency tracking

## Implementation Highlights

### ✅ Completed Components

1. **Project Infrastructure**
   - [`config.yaml`](file:///c:/Projeto/Python/ProjetoDS/config.yaml) - Centralized configuration
   - [`requirements.txt`](file:///c:/Projeto/Python/ProjetoDS/requirements.txt) - Dependency management
   - [`Makefile`](file:///c:/Projeto/Python/ProjetoDS/Makefile) - Automation layer
   - [`.gitignore`](file:///c:/Projeto/Python/ProjetoDS/.gitignore) - Version control exclusions

2. **Utilities Layer** (`src/utils/`)
   - [`logger.py`](file:///c:/Projeto/Python/ProjetoDS/src/utils/logger.py) - Loguru-based structured logging
   - [`benchmark.py`](file:///c:/Projeto/Python/ProjetoDS/src/utils/benchmark.py) - Performance monitoring

3. **Data Layer** (`src/data/`)
   - [`downloader.py`](file:///c:/Projeto/Python/ProjetoDS/src/data/downloader.py) - NYC Taxi data downloader with retry logic
   - [`catalog.py`](file:///c:/Projeto/Python/ProjetoDS/src/data/catalog.py) - DuckDB catalog with schema validation
   - [`aggregator.py`](file:///c:/Projeto/Python/ProjetoDS/src/data/aggregator.py) - Event-to-time-series aggregation

4. **Feature Engineering** (`src/features/`)
   - [`factory.py`](file:///c:/Projeto/Python/ProjetoDS/src/features/factory.py) - Comprehensive feature generation:
     - Lag features (1h, 24h, 168h)
     - Rolling statistics (24h, 7d, 28d windows)
     - Calendar features (hour, day, weekend, month)
     - Fourier seasonality (daily & weekly cycles)
     - Quality flags (sparsity, zero streaks)
   - [`leakage_validator.py`](file:///c:/Projeto/Python/ProjetoDS/src/features/leakage_validator.py) - Anti-leakage testing

5. **Evaluation** (`src/evaluation/`)
   - [`metrics.py`](file:///c:/Projeto/Python/ProjetoDS/src/evaluation/metrics.py) - MAE, sMAPE, WAPE, RMSE

6. **CLI Interface**
   - [`cli.py`](file:///c:/Projeto/Python/ProjetoDS/cli.py) - Command-line interface with commands:
     - `download` - Download NYC Taxi data
     - `catalog` - Register files in DuckDB
     - `aggregate` - Create time series
     - `features` - Generate features with validation
     - `pipeline` - Run full end-to-end pipeline
     - `info` - System information

7. **Documentation**
   - [`README.md`](file:///c:/Projeto/Python/ProjetoDS/README.md) - Comprehensive project documentation

### 🚧 Optional Extensions (Not Yet Implemented)

The following components are designed but not implemented (optional for MVP):

- `src/models/splitter.py` - Temporal train/test splitter
- `src/models/baseline.py` - Seasonal naive baseline
- `src/models/lightgbm_model.py` - LightGBM forecaster
- `src/evaluation/reporter.py` - Report generator
- `tests/` - Unit test suite

These can be added if you want to train and evaluate models. The current implementation focuses on the **data processing and feature engineering pipeline**, which is the most critical and complex part.

## Quick Start

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Run Pipeline (Sample Mode)

```bash
# Download 1 month of data and process
python cli.py pipeline --sample --months 1
```

### 3. Check System Info

```bash
python cli.py info
```

## Project Structure

```
TaxiFlow/
├── config.yaml           # Configuration
├── requirements.txt      # Dependencies
├── Makefile             # Automation
├── cli.py               # CLI interface
├── README.md            # Documentation
│
├── src/
│   ├── utils/           # Logging & benchmarking
│   ├── data/            # Data download, catalog, aggregation
│   ├── features/        # Feature engineering & validation
│   ├── models/          # Model components (optional)
│   └── evaluation/      # Metrics & reporting
│
├── data/                # Data files (created on first run)
├── models/              # Saved models
└── reports/             # Generated reports
```

## Key Features

✅ **Local-first**: No cloud dependencies, runs entirely on local machine  
✅ **DuckDB integration**: Efficient SQL analytics on Parquet files  
✅ **Polars-based**: Fast DataFrame operations with lazy evaluation  
✅ **Anti-leakage validation**: Explicit checks prevent temporal data leakage  
✅ **Performance monitoring**: Track time, memory, and disk usage  
✅ **Reproducible**: CLI + Makefile for consistent execution  
✅ **Modular**: Clean separation of concerns across layers  

## Next Steps (Optional)

If you want to extend the pipeline:

1. **Implement model training**:
   - Create `splitter.py` for temporal cross-validation
   - Build `baseline.py` for seasonal naive forecasting
   - Implement `lightgbm_model.py` for ML forecasting

2. **Add tests**:
   - Unit tests for data processing
   - Integration tests for full pipeline
   - Anti-leakage validation tests

3. **Generate reports**:
   - Create `reporter.py` for evaluation reports
   - Add visualizations of predictions
   - Generate benchmark reports

## Architecture Improvements Over Standard Approaches

1. **Modular layer design** instead of monolithic notebooks
2. **DuckDB catalog** for metadata management
3. **Explicit anti-leakage validation** framework
4. **Configuration-driven** execution
5. **Computational benchmarking** built-in
6. **CLI interface** for reproducibility

---

**Status**: Ready to download data and generate features! 🚀
