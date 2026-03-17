# Tech Lead Level Improvements for TaxiFlow
## Local-First Performance & Data Engineering Excellence

Elevate TaxiFlow to production-grade quality with **focus on local performance optimization** for efficient large-scale taxi demand analysis on a single machine.

## Core Objective

> **Enable performant, local-first analysis of millions of taxi trips on commodity hardware through optimized data engineering practices.**

## Current State Assessment

### Strengths ✅
- Modular architecture with clear separation
- Modern tools: DuckDB (analytics), Polars (DataFrames), Loguru (logging)
- Working pipeline: download → catalog → aggregate → features
- Basic performance benchmarking
- Solid test foundation

### Performance & Engineering Gaps ⚠️

**Performance Critical:**
- 🔴 No lazy evaluation strategy - loading entire DataFrames into memory
- 🔴 No streaming/chunking for large files
- 🔴 Manual connection management - no pooling/reuse
- 🔴 No query result caching
- 🔴 Limited parallelization opportunities
- 🔴 No memory profiling/limits enforcement

**Code Quality:**
- 🟡 Limited type hints - no IDE autocomplete/validation
- 🟡 Basic error handling - no retry/resilience patterns
- 🟡 Manual resource cleanup - prone to leaks
- 🟡 Missing pre-commit hooks/linters

**Observability:**
- 🟡 Basic logging - no structured fields/correlation
- 🟡 No performance metrics collection
- 🟡 No progress indicators for long operations

## Proposed Changes

### Phase 1: Performance Foundation (CRITICAL)

#### 1.1 Lazy Evaluation & Streaming

**[MODIFY]** [aggregator.py](file:///c:/Projeto/Python/TaxiFlow/src/data/aggregator.py)

**Current issue:** Loads all data into memory at once
```python
# Current: Eager loading
df = pl.read_parquet(timeseries_path)  # Loads everything
```

**Improvements:**
- Use Polars `scan_parquet` for lazy evaluation
- Process data in streaming mode with `sink_parquet`
- Add chunk-based processing for large zones
- Implement configurable batch sizes

```python
# Improved: Lazy loading
df = pl.scan_parquet(timeseries_path)  # Schema only
result = df.filter(...).group_by(...).collect(streaming=True)  # Streaming execution
```

**[MODIFY]** [factory.py](file:///c:/Projeto/Python/TaxiFlow/src/features/factory.py)

- Use lazy DataFrames throughout
- Stream feature generation per zone batch
- Minimize materialization points

---

#### 1.2 DuckDB Connection Pooling & Optimization

**[NEW]** [connection_pool.py](file:///c:/Projeto/Python/TaxiFlow/src/utils/connection_pool.py)

Thread-safe DuckDB connection pool:
- Reuse connections across operations
- Configurable pool size (default: 4 connections)
- Automatic cleanup on shutdown
- Connection health monitoring

```python
class DuckDBPool:
    def __init__(self, db_path: str, pool_size: int = 4):
        self._pool = queue.Queue(maxsize=pool_size)
        self._connections = []
        # Initialize pool
    
    @contextmanager
    def get_connection(self):
        """Get pooled connection with automatic return."""
        conn = self._pool.get()
        try:
            yield conn
        finally:
            self._pool.put(conn)
```

**[MODIFY]** [catalog.py](file:///c:/Projeto/Python/TaxiFlow/src/data/catalog.py)

- Use connection pool instead of single connection
- Add context manager support: `with catalog:`
- Configure DuckDB for performance:
  ```sql
  SET threads TO 4;
  SET memory_limit = '4GB';
  SET temp_directory = 'data/temp';
  ```

---

#### 1.3 Intelligent Caching Layer

**[NEW]** [cache.py](file:///c:/Projeto/Python/TaxiFlow/src/utils/cache.py)

Memory-aware LRU cache for expensive operations:
- Cache catalog queries (file metadata)
- Cache intermediate aggregations
- TTL-based expiration
- Memory pressure monitoring - auto-evict if needed

```python
@dataclass
class CacheEntry:
    key: str
    value: Any
    created_at: datetime
    size_bytes: int
    access_count: int

class SmartCache:
    def __init__(self, max_memory_mb: int = 500, ttl_seconds: int = 3600):
        # LRU cache with memory awareness
```

**Apply to:**
- `DuckDBCatalog.get_data_quality_report()` - rarely changes
- `TimeSeriesAggregator.get_statistics()` - expensive computation
- Repeated DuckDB queries

---

#### 1.4 Parallel Processing Optimization

**[NEW]** [parallel_processor.py](file:///c:/Projeto/Python/TaxiFlow/src/utils/parallel_processor.py)

Zone-level parallelization for feature generation:
- Process independent zones in parallel
- Use `multiprocessing.Pool` for CPU-bound tasks
- Async I/O for download operations
- Progress tracking with `tqdm`

```python
def process_zone_batch(zone_ids: List[int], df: pl.LazyFrame) -> pl.DataFrame:
    """Process features for a batch of zones in parallel."""
    with Pool(processes=cpu_count()) as pool:
        results = pool.map(generate_features_for_zone, zone_ids)
    return pl.concat(results)
```

---

### Phase 2: Resource Management & Resilience

#### 2.1 Context Managers for Resources

**[MODIFY]** All resource-heavy classes

Add `__enter__`/`__exit__` for automatic cleanup:

```python
class DuckDBCatalog:
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False

# Usage
with DuckDBCatalog() as catalog:
    catalog.register_parquet_files()  # Auto-closes on exit
```

---

#### 2.2 Memory Profiling & Limits

**[NEW]** [memory_guard.py](file:///c:/Projeto/Python/TaxiFlow/src/utils/memory_guard.py)

Prevent OOM errors with memory monitoring:
- Pre-flight memory checks before operations
- Automatic fallback to streaming mode
- Memory usage warnings at thresholds (75%, 90%)
- Integration with existing `memory.py`

```python
@memory_guard(max_memory_gb=6, fallback_to_streaming=True)
def generate_all_features(self, df: pl.DataFrame) -> pl.DataFrame:
    # Automatically switches to streaming if memory pressure detected
```

---

#### 2.3 Retry Logic & Error Recovery

**[NEW]** [retry.py](file:///c:/Projeto/Python/TaxiFlow/src/utils/retry.py)

Smart retry with exponential backoff:
```python
@retry(
    max_attempts=3,
    backoff_base=2,
    exceptions=(requests.RequestException, duckdb.IOException),
    jitter=True
)
def download_file(url: str) -> bytes:
    # Automatically retried on transient failures
```

**[MODIFY]** [exceptions.py](file:///c:/Projeto/Python/TaxiFlow/src/utils/exceptions.py)

Categorize errors:
```python
class RetryableError(TaxiFlowException):
    """Transient error - safe to retry."""
    pass

class PermanentError(TaxiFlowException):
    """Permanent failure - do not retry."""
    pass
```

---

### Phase 3: Observability & Monitoring

#### 3.1 Performance Metrics Collection

**[NEW]** [metrics.py](file:///c:/Projeto/Python/TaxiFlow/src/utils/metrics.py)

Track performance KPIs:
- Records processed per second
- Memory high-water mark
- Cache hit ratio
- Query execution times
- Disk I/O bandwidth

```python
class MetricsCollector:
    def record_operation(self, name: str, duration: float, rows: int, bytes: int):
        self.metrics[name] = {
            'duration_sec': duration,
            'rows_per_sec': rows / duration,
            'mb_per_sec': (bytes / 1024**2) / duration
        }
```

**Export formats:**
- JSON for logging
- Prometheus format for monitoring tools
- DataFrame for analysis

---

#### 3.2 Structured Logging with Context

**[MODIFY]** [logger.py](file:///c:/Projeto/Python/TaxiFlow/src/utils/logger.py)

Add correlation IDs and structured fields:
```python
with log_context(pipeline_run_id='abc123', zone_id=100):
    logger.info("Processing zone", rows=50000, memory_mb=124.5)
    # Logs: [pipeline_run_id=abc123 zone_id=100] Processing zone rows=50000 memory_mb=124.5
```

---

#### 3.3 Progress Tracking

**[NEW]** [progress.py](file:///c:/Projeto/Python/TaxiFlow/src/utils/progress.py)

Rich progress bars for long operations:
```python
with progress_bar("Downloading files", total=len(files)) as pbar:
    for file in files:
        download(file)
        pbar.update(1)
```

---

### Phase 4: Code Quality & Developer Experience

#### 4.1 Type Safety

**[MODIFY]** All modules - add comprehensive type hints

**[NEW]** [config_models.py](file:///c:/Projeto/Python/TaxiFlow/src/config_models.py)

Pydantic models for config validation:
```python
class DataConfig(BaseModel):
    raw_data_path: Path
    catalog_db: Path
    
    @validator('catalog_db')
    def ensure_parent_exists(cls, v):
        v.parent.mkdir(parents=True, exist_ok=True)
        return v
```

---

#### 4.2 Pre-commit Hooks

**[NEW]** [.pre-commit-config.yaml](file:///c:/Projeto/Python/TaxiFlow/.pre-commit-config.yaml)

```yaml
repos:
  - repo: https://github.com/psf/black
    rev: 24.1.1
    hooks:
      - id: black
  
  - repo: https://github.com/astral-sh/ruff-pre-commit
    rev: v0.1.14
    hooks:
      - id: ruff
        args: [--fix]
  
  - repo: https://github.com/pre-commit/mirrors-mypy
    rev: v1.8.0
    hooks:
      - id: mypy
        additional_dependencies: [types-PyYAML, types-requests]
```

**[NEW]** [pyproject.toml](file:///c:/Projeto/Python/TaxiFlow/pyproject.toml)

```toml
[tool.black]
line-length = 100
target-version = ['py310']

[tool.ruff]
line-length = 100
select = ["E", "F", "I", "N", "UP", "PL", "RUF"]

[tool.mypy]
strict = true
warn_return_any = true
warn_unused_configs = true
```

---

#### 4.3 Enhanced Makefile

**[MODIFY]** [Makefile](file:///c:/Projeto/Python/TaxiFlow/Makefile)

```makefile
.PHONY: install test lint format profile

install:
	pip install -r requirements.txt -r requirements-dev.txt
	pre-commit install

format:
	black src tests
	ruff src tests --fix
	isort src tests

lint:
	black --check src tests
	ruff src tests
	mypy src

test:
	pytest tests/ -v --cov=src --cov-report=html --cov-report=term

test-fast:
	pytest tests/unit -v -m "not slow"

profile:
	python -m cProfile -o profile.stats cli.py pipeline --sample --months 1
	python -m pstats profile.stats

benchmark:
	pytest tests/benchmarks --benchmark-only --benchmark-autosave
```

---

### Phase 5: Testing & Validation

#### 5.1 Property-Based Testing

**[NEW]** [tests/property_tests/test_aggregation.py](file:///c:/Projeto/Python/TaxiFlow/tests/property_tests/)

```python
from hypothesis import given, strategies as st

@given(
    timestamps=st.lists(st.datetimes(), min_size=10),
    zone_ids=st.lists(st.integers(min_value=1, max_value=265), min_size=10)
)
def test_aggregation_preserves_total_count(timestamps, zone_ids):
    """Aggregation should preserve total trip count."""
    # Property: sum(aggregated) == len(original)
```

---

#### 5.2 Performance Benchmarks

**[NEW]** [tests/benchmarks/test_performance.py](file:///c:/Projeto/Python/TaxiFlow/tests/benchmarks/)

```python
def test_feature_generation_benchmark(benchmark, sample_timeseries):
    """Benchmark feature generation performance."""
    factory = FeatureFactory()
    
    result = benchmark(factory.generate_all_features, sample_timeseries)
    
    # Assert performance SLAs
    assert benchmark.stats.stats.mean < 5.0  # < 5 seconds for 10K rows
```

---

## Verification Plan

### Performance Validation

1. **Memory profiling**
   ```bash
   make profile
   # Verify: peak memory < 4GB for 1 year of data
   ```

2. **Benchmark suite**
   ```bash
   make benchmark
   # Verify: throughput > 100K rows/sec
   ```

3. **Load test**
   ```bash
   python cli.py pipeline --months 12  # Full year
   # Monitor: memory, disk I/O, CPU utilization
   ```

### Code Quality

4. **Type checking**
   ```bash
   make lint
   # Expect: no mypy errors
   ```

5. **Test coverage**
   ```bash
   make test
   # Target: 80%+ coverage
   ```

### Functional Validation

6. **Integration test**
   ```bash
   pytest tests/integration/test_full_pipeline.py
   # Verify: end-to-end execution with streaming
   ```

---

## Implementation Priority

### 🔴 Phase 1 (CRITICAL - Performance)
1. ⬜ Lazy evaluation with `scan_parquet` + streaming
2. ⬜ DuckDB connection pooling
3. ⬜ Context managers for resources
4. ⬜ Memory guard with fallback logic
5. ⬜ Query/result caching

### 🟡 Phase 2 (HIGH - Quality)
6. ⬜ Comprehensive type hints
7. ⬜ Retry logic & error categorization
8. ⬜ Parallel zone processing
9. ⬜ Pre-commit hooks
10. ⬜ Performance metrics collection

### 🟢 Phase 3 (MEDIUM - Polish)
11. ⬜ Structured logging with context
12. ⬜ Progress indicators
13. ⬜ Property-based tests
14. ⬜ Performance benchmarks
15. ⬜ Documentation (ADRs)

---

## Quick Start

To begin implementing these improvements:

```bash
# 1. Create a feature branch
git checkout -b feature/tech-lead-improvements

# 2. Start with Phase 1 - Item 1 (Lazy Evaluation)
# Edit: src/data/aggregator.py
# Replace pl.read_parquet() with pl.scan_parquet()

# 3. Run tests to verify
pytest tests/unit/test_aggregator.py -v

# 4. Profile memory usage
make profile

# 5. Proceed to next item
```

---

**Next Steps:** Start with Phase 1 improvements to unlock significant performance gains on local hardware.
