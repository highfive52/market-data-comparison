# Local Development Environment Setup

## Development Runbook

**Environment:** WSL2 / Ubuntu
**Python:** 3.12
**Package Manager:** uv
**Version Control:** Git
**Cloud Platform:** Databricks (optional)
**Transformation Framework:** dbt (optional)

---

## 1. Verify Prerequisites

Verify that the required tools are installed:

```bash
python3 --version
uv --version
git --version
make --version
```

Install missing Ubuntu utilities as needed:

```bash
sudo apt update
apt list --upgradable
sudo apt upgrade
sudo apt install -y git make curl build-essential
```

If `uv` is not installed:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

Restart the terminal or reload the shell configuration, then verify:

```bash
uv --version
```

**Notes:**

- `build-essential` provides the compiler and development tools needed by Python packages that build native extensions.
- `curl` is used for downloading installation scripts and other resources.
- Git and Make are standard development tools.

---

## 2. Create a Local Project

Navigate to your preferred development directory:

```bash
cd /mnt/c/working/<your-projects-directory>
```

Create a new Python package project:

```bash
uv init --package <project-name>
cd <project-name>
```

For example:

```bash
uv init --package market-data-comparison
cd market-data-comparison
```

Pin the project to Python 3.12:

```bash
uv python pin 3.12
```

Review the generated project files:

```bash
ls -la
git status
```

The `--package` option initializes a package-oriented project using a `src/` directory.

A typical starting structure is:

```text
project-name/
├── .python-version
├── README.md
├── pyproject.toml
├── src/
│   └── project_name/
│       └── __init__.py
└── tests/
```

The exact generated files may vary with the installed uv version.

Initialize Git if it has not already been initialized:

```bash
git init
```

---

## 3. Configure Python Dependencies

Keep production dependencies specific to the application being developed.

Add production dependencies as needed:

```bash
uv add <package-name>
```

Examples:

```bash
uv add pandas
uv add pyarrow
uv add databricks-sdk
```

Add standard development dependencies:

```bash
uv add --dev pytest ruff pre-commit
```

Add optional dbt support if required:

```bash
uv add --dev dbt-databricks
```

Synchronize the project environment:

```bash
uv sync
```

Verify the Python environment:

```bash
uv run python --version
uv run python -c "import sys; print(sys.executable)"
```

Use `uv run` to execute project commands within the managed environment.

**Dependency management notes:**

- Production dependencies belong in the project's main dependency group.
- Development tools belong in the development dependency group.
- `uv.lock` records resolved dependency versions and should be committed to Git.
- Use `uv sync` to recreate or synchronize the local environment from the project configuration and lockfile.

---

## 4. Configure Git

Set your Git identity if it is not already configured:

```bash
git config --global user.name "Your Name"
git config --global user.email "your.email@example.com"
```

Verify the configuration:

```bash
git config --global --list
```

Review the generated `.gitignore` and ensure it excludes local environment files and generated artifacts.

A recommended baseline for Python, Databricks, and dbt projects is:

```gitignore
# Python virtual environments
.venv/
venv/

# Environment variables and secrets
.env
.env.*
!.env.example

# Python cache and compiled files
__pycache__/
*.py[cod]
*$py.class

# Testing and coverage
.pytest_cache/
.coverage
.coverage.*
htmlcov/

# Linting and formatting
.ruff_cache/

# Build artifacts
build/
dist/
*.egg-info/

# Jupyter
.ipynb_checkpoints/

# IDE and editor
.vscode/
.idea/

# OS files
.DS_Store
Thumbs.db

# Databricks
.databricks/

# dbt
dbt_packages/
target/
logs/
```

The `.env.example` exception allows a template of required environment variables to be committed without exposing actual credentials.

Never commit secrets, access tokens, passwords, or local authentication files.

---

## 5. Configure Code Quality Tools

### 5.1 Configure Ruff

Ruff provides Python linting and formatting.

Run linting:

```bash
uv run ruff check .
```

Check formatting:

```bash
uv run ruff format --check .
```

Apply formatting:

```bash
uv run ruff format .
```

Use the `pyproject.toml` file to configure Ruff as the project grows.

### 5.2 Configure pytest

Create the tests directory and a smoke test:

```bash
mkdir -p tests
touch tests/test_smoke.py
```

Add the following test:

```python
def test_smoke():
    """Verify that pytest can discover and run tests."""
    assert True
```

Run pytest:

```bash
uv run pytest
```

The smoke test confirms that pytest is installed, discovers the project's tests, and executes them successfully.

Replace or supplement the smoke test with meaningful application tests as development progresses.

### 5.3 Configure pre-commit

Create the pre-commit configuration:

```bash
touch .pre-commit-config.yaml
```

Add the following configuration:

```yaml
# See https://pre-commit.com for more information
# See https://pre-commit.com/hooks.html for more hooks

repos:
  # Ruff linting and formatting
  - repo: https://github.com/astral-sh/ruff-pre-commit
    rev: v0.14.10
    hooks:
      - id: ruff
        args: [--fix]
      - id: ruff-format

  # General file checks
  - repo: https://github.com/pre-commit/pre-commit-hooks
    rev: v6.0.0
    hooks:
      - id: check-yaml
      - id: check-toml
      - id: check-json
      - id: end-of-file-fixer
      - id: trailing-whitespace
      - id: check-merge-conflict
      - id: check-added-large-files
```

Install the Git hooks:

```bash
uv run pre-commit install
```

Run all configured hooks against the repository:

```bash
uv run pre-commit run --all-files
```

**Pre-commit behavior:**

- Ruff checks and automatically fixes Python linting and formatting issues.
- General hooks validate configuration files and repository hygiene.
- Some hooks automatically modify files, such as removing trailing whitespace or adding missing final newlines.
- If files are modified, review the changes and rerun the hooks to verify they pass.

Pre-commit is intended for fast checks before committing. The full test suite is handled separately through `make check` and CI.

---

## 6. Configure the Makefile

Create a `Makefile` in the project root:

```bash
touch Makefile
```

Add the following targets:

```makefile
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
```

**Note:** Makefile recipes must begin with a tab character, not spaces.

The Databricks targets are optional and require the Databricks CLI and a valid `databricks.yml` configuration.

### Common Development Commands

Install or synchronize dependencies:

```bash
make install
```

Apply Python formatting:

```bash
make format
```

Run code quality checks and tests:

```bash
make check
```

Run all pre-commit hooks:

```bash
make pre-commit
```

Build the Python wheel:

```bash
make build
```

Clean generated artifacts:

```bash
make clean
```

### Recommended Development Workflow

Before committing:

```bash
# Apply formatting
make format

# Run linting, tests, and formatting checks
make check

# Run repository-wide pre-commit hooks
make pre-commit

# Review changes
git status
git diff
```

`make check` is intentionally non-mutating. It verifies the code without silently changing files.

---

## 7. Optional: Configure Databricks Development Access

These steps are only necessary for projects that deploy to Databricks.

### 7.1 Install the Databricks CLI

Follow the official installation instructions:

https://docs.databricks.com/aws/en/dev-tools/cli/install

Verify the installation:

```bash
databricks --version
```

### 7.2 Configure a Databricks CLI Profile

Databricks CLI profiles are stored in:

```text
~/.databrickscfg
```

Authenticate to the development workspace:

```bash
databricks auth login \
  --host <databricks-workspace-url> \
  --profile <profile-name>
```

For example:

```bash
databricks auth login \
  --host https://dbc-82a27b1c-6768.cloud.databricks.com \
  --profile MDP
```

Follow the interactive authentication instructions.

Verify the profile:

```bash
databricks auth describe --profile MDP
```

A single profile can be used for multiple deployment targets when those targets share the same workspace and authentication context.

If environments use separate workspaces or credentials, configure separate profiles, such as:

- `MDP-DEV`
- `MDP-QA`
- `MDP-PROD`

Do not commit Databricks credentials or authentication configuration to Git.

### 7.3 Configure the Environment Catalog Structure

For projects using Unity Catalog, the environment design can use three catalogs, with Bronze, Silver, and Gold represented as schemas within each catalog.

| Environment | Catalog | Schemas |
|---|---|---|
| Development | `mdc_dev` | `bronze`, `silver`, `gold` |
| QA | `mdc_qa` | `bronze`, `silver`, `gold` |
| Production | `mdc_prod` | `bronze`, `silver`, `gold` |

The resulting Unity Catalog structure is:

```text
mdc_dev
├── bronze
├── silver
└── gold

mdc_qa
├── bronze
├── silver
└── gold

mdc_prod
├── bronze
├── silver
└── gold
```

These catalog names are examples; use the actual catalog names provisioned in the Databricks workspace.

The development environment should be the default destination for routine development and testing. QA and production deployments should use their corresponding catalogs and appropriate workspace permissions.

### 7.4 Configure Databricks Asset Bundles

Databricks Asset Bundles allow project resources to be defined and deployed consistently across environments.

A bundle requires a `databricks.yml` file in the project root.

A typical configuration uses a variable for the catalog and defines a target for each environment:

```yaml
bundle:
  name: market-data-comparison

variables:
  catalog:
    description: Unity Catalog environment catalog

targets:
  dev:
    mode: development
    default: true
    workspace:
      profile: MDP
    variables:
      catalog: mdc_dev

  qa:
    mode: production
    workspace:
      profile: MDP
    variables:
      catalog: mdc_qa

  prod:
    mode: production
    workspace:
      profile: MDP
    variables:
      catalog: mdc_prod
```

This is a starting configuration, not a complete deployment definition. Additional workspace settings, permissions, resource definitions, and deployment paths may be required.

Resource definitions should reference the catalog variable rather than hardcoding an environment-specific catalog.

For example:

```yaml
catalog_name: ${var.catalog}
```

Use the same target-specific catalog configuration for jobs, pipelines, and other deployed resources.

### 7.5 Inspect Existing Workspace Deployments

Before deploying a new bundle, inspect the workspace for existing resources and deployment state.

List workspace user directories:

```bash
databricks workspace list /Workspace/Users --profile MDP
```

Inspect the relevant user directory:

```bash
databricks workspace list /Workspace/Users/<your-user> --profile MDP
```

Inspect the conventional Asset Bundle state directory:

```bash
databricks workspace list /Workspace/Users/<your-user>/.bundle --profile MDP
```

These directories can contain deployment state associated with previous bundle deployments.

List deployments registered through the Bundle Deployments API:

```bash
databricks bundle-deployments list-deployments --profile MDP
```

**Important distinctions:**

- Workspace listings show directories and resources, not necessarily active deployments.
- The Bundle Deployments API lists deployments registered through that API. An empty result does not prove that no older bundle deployments or manually created resources exist.
- The `.bundle` directory can contain previous deployment state.
- Do not delete existing directories or resources until their ownership and purpose are understood.

To inspect an existing deployment:

```bash
databricks bundle-deployments get-deployment deployments/<deployment-id> --profile MDP
```

List its resources:

```bash
databricks bundle-deployments list-resources deployments/<deployment-id> --profile MDP
```

For a local bundle that has already been initialized and deployed, retrieve its remote state:

```bash
databricks bundle summary -t dev --force-pull --profile MDP
```

Run this command from the directory containing `databricks.yml`, or configure `DATABRICKS_BUNDLE_ROOT`.

The summary command examines the current local bundle; it does not inventory every bundle in the workspace.

### 7.6 Validate and Deploy

Once the bundle configuration and resource definitions are in place, validate the development target:

```bash
databricks bundle validate -t dev
```

Deploy to development:

```bash
databricks bundle deploy -t dev
```

For QA:

```bash
databricks bundle validate -t qa
databricks bundle deploy -t qa
```

For production:

```bash
databricks bundle validate -t prod
databricks bundle deploy -t prod
```

Alternatively, use the Makefile targets:

```bash
make bundle-validate
make bundle-deploy
```

Specify another target when required:

```bash
make bundle-validate BUNDLE_TARGET=qa
make bundle-deploy BUNDLE_TARGET=qa
```

```bash
make bundle-validate BUNDLE_TARGET=prod
make bundle-deploy BUNDLE_TARGET=prod
```

Deployments to QA and production should follow the project's approval and release process. Do not use production deployment as part of routine local development.

### 7.7 Verify Catalog and Schema Access

After deployment, verify that the expected catalogs and schemas exist and that the authenticated identity has the required permissions.

For example, using a Databricks SQL warehouse:

```sql
SHOW CATALOGS;

SHOW SCHEMAS IN mdc_dev;

SHOW SCHEMAS IN mdc_qa;

SHOW SCHEMAS IN mdc_prod;
```

Schema creation and grants can be managed through deployment resources or by the Databricks administrator.

---

## 8. Optional: Configure dbt

For projects using dbt with Databricks, configure a local profile in:

```text
~/.dbt/profiles.yml
```

The profile should reference the appropriate:

- Databricks workspace
- Authentication method
- Unity Catalog catalog
- Schema
- SQL warehouse

Validate the connection:

```bash
uv run dbt debug
```

For multi-environment deployments, configure the dbt target to use the corresponding catalog:

- `dev` → `mdc_dev`
- `qa` → `mdc_qa`
- `prod` → `mdc_prod`

Keep the dbt profile and target configuration consistent with the project's deployment process.

For Databricks-managed execution, run dbt through the configured Databricks job when that is the established workflow.

Do not commit local dbt credentials or profile files to Git.

---

## 9. Final Environment Validation

Run the following checks from the project root.

### Python Environment

```bash
uv run python --version
uv run python -c "import sys; print(sys.executable)"
```

### Dependency Synchronization

```bash
uv sync
```

### Code Quality and Tests

```bash
make format
make check
```

### Pre-commit Hooks

```bash
make pre-commit
```

Review any automatically modified files and rerun the hooks if necessary.

### Package Build

```bash
make build
```

### Git Status

```bash
git status
```

For Databricks projects, also validate:

```bash
databricks auth describe --profile MDP
databricks bundle validate -t dev
```

---

## 10. Initial Git Commit

If Git has not already been initialized, initialize it:

```bash
git init
```

Stage the project files:

```bash
git add .
```

Review the staged changes:

```bash
git diff --cached
```

Verify that generated artifacts, local environment files, and credentials are excluded.

Create the initial commit:

```bash
git commit -m "chore: initialize local development environment"
```

A remote Git repository can be created and connected later:

```bash
git remote add origin <repository-url>
git branch -M main
git push -u origin main
```

---

## Setup Checklist

### Standard Development Environment

- [ ] Required system tools installed
- [ ] Local project initialized with `uv`
- [ ] Python version pinned
- [ ] Git initialized and configured
- [ ] Python dependencies installed
- [ ] `.gitignore` reviewed
- [ ] Ruff configured and validated
- [ ] pytest configured and validated
- [ ] `.pre-commit-config.yaml` created
- [ ] pre-commit installed
- [ ] Makefile created
- [ ] Formatting applied
- [ ] `make check` passes
- [ ] `make pre-commit` passes
- [ ] Python wheel builds successfully
- [ ] Initial Git commit created

### Optional Databricks Setup

- [ ] Databricks CLI installed
- [ ] Databricks profile authenticated
- [ ] Existing workspace resources inspected
- [ ] Existing bundle deployment state inspected
- [ ] Unity Catalog environment structure confirmed
- [ ] Bundle configuration created
- [ ] Development target validated
- [ ] Development deployment completed

### Optional dbt Setup

- [ ] dbt-databricks installed
- [ ] Local dbt profile configured
- [ ] dbt connection validated
- [ ] Environment targets configured

---
