.PHONY: help setup download aggregate features split train evaluate clean test lint format

help:
	@echo "Local-First Event-Based Demand Forecasting Pipeline"
	@echo ""
	@echo "Available targets:"
	@echo "  setup      - Install dependencies and initialize environment"
	@echo "  download   - Download NYC TLC Yellow Taxi data"
	@echo "  aggregate  - Transform events to time series"
	@echo "  features   - Generate features from time series"
	@echo "  split      - Create train/validation/test splits"
	@echo "  train      - Train baseline and LightGBM models"
	@echo "  evaluate   - Generate evaluation reports"
	@echo "  pipeline   - Run full pipeline (download -> evaluate)"
	@echo "  test       - Run test suite"
	@echo "  lint       - Run code quality checks"
	@echo "  format     - Format code with black and isort"
	@echo "  clean      - Remove generated files"

setup:
	@echo "Installing dependencies..."
	pip install -r requirements.txt
	@echo "Creating directory structure..."
	python -c "import os; [os.makedirs(d, exist_ok=True) for d in ['data/raw', 'data/processed', 'data/features', 'data/splits', 'models', 'reports', 'logs']]"
	@echo "Setup complete!"

download:
	@echo "Downloading NYC TLC data..."
	python cli.py download --config config.yaml

aggregate:
	@echo "Aggregating events to time series..."
	python cli.py aggregate --config config.yaml

features:
	@echo "Generating features..."
	python cli.py features --config config.yaml

split:
	@echo "Creating train/validation/test splits..."
	python cli.py split --config config.yaml

train:
	@echo "Training models..."
	python cli.py train --config config.yaml

evaluate:
	@echo "Evaluating models and generating reports..."
	python cli.py evaluate --config config.yaml

pipeline: download aggregate features split train evaluate
	@echo "Full pipeline completed!"

test:
	@echo "Running test suite..."
	pytest tests/ -v --cov=src --cov-report=term --cov-report=html

lint:
	@echo "Running code quality checks..."
	flake8 src/ tests/ cli.py --max-line-length=100
	black src/ tests/ cli.py --check
	isort src/ tests/ cli.py --check-only

format:
	@echo "Formatting code..."
	black src/ tests/ cli.py
	isort src/ tests/ cli.py

clean:
	@echo "Cleaning generated files..."
	rm -rf data/processed/* data/features/* data/splits/* models/* reports/*
	rm -rf __pycache__ .pytest_cache htmlcov .coverage
	find . -type d -name "__pycache__" -exec rm -rf {} +
	find . -type f -name "*.pyc" -delete
	@echo "Clean complete!"

# Quick development targets
dev-setup: setup
	@echo "Development environment ready!"

quick-test:
	@echo "Running quick test with sample data..."
	python cli.py pipeline --sample --months 1
