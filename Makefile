.PHONY: install test lint format check pre-commit build \
        bundle-validate bundle-deploy clean

# Python environment
install:
	uv sync

# Testing and code quality
test:
	uv run pytest

lint:
	uv run ruff check .

format:
	uv run ruff format .

check: lint test
	uv run ruff format --check .

pre-commit:
	uv run pre-commit run --all-files

# Python package
build:
	uv build --wheel

# Databricks Asset Bundles
BUNDLE_TARGET ?= dev

bundle-validate:
	databricks bundle validate -t $(BUNDLE_TARGET)

bundle-deploy:
	databricks bundle deploy -t $(BUNDLE_TARGET)

# Cleanup
clean:
	rm -rf .pytest_cache .ruff_cache dist
