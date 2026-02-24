.PHONY: install format lint test clean

install:
	pip install -e ".[dev]"

format:
	black backtest_engine tests
	ruff check --fix backtest_engine tests

lint:
	ruff check backtest_engine tests
	black --check backtest_engine tests

test:
	pytest tests/ut -v --tb=short

test-cov:
	pytest tests/ut -v --tb=short --cov=backtest_engine --cov-report=term-missing

clean:
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name "*.egg-info" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name ".pytest_cache" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name ".ruff_cache" -exec rm -rf {} + 2>/dev/null || true
