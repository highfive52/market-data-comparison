
.PHONY: install test lint lint-fix format check pre-commit build \
        bundle-validate bundle-deploy dashboard clean

# Python environment
install:
	uv sync

# Testing and code quality
test:
	uv run pytest

lint:
	uv run ruff check .

lint-fix:
	uv run ruff check --fix .

format:
	uv run ruff format .

check: lint-fix format test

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

# Streamlit dashboard
dashboard:
	uv run streamlit run streamlit/app.py

# Cleanup
clean:
	rm -rf .pytest_cache .ruff_cache dist
