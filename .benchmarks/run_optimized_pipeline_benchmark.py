"""Backward-compatible wrapper for the renamed EventFoundry benchmark."""

from pathlib import Path
import runpy


if __name__ == "__main__":
    benchmark_path = Path(__file__).with_name("run_eventfoundry_benchmark.py")
    runpy.run_path(str(benchmark_path), run_name="__main__")
