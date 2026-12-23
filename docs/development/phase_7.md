# Phase 7 — CI/CD and QA Deployment

## Objective

Establish a repeatable promotion path for the Market Data Comparison data platform, with Databricks Asset Bundles managing environment-specific resources and GitHub Actions automating validation and QA deployment.

Phase 7 focuses on the data platform: dbt models and Databricks resources that create and maintain the QA data objects. The Streamlit application is a consumer of Gold data and is outside this phase's deployment scope.

The guiding ownership boundaries remain:

- Databricks Asset Bundles deploy supported Databricks resources.
- Provider ingestion jobs land source files in Unity Catalog Volumes.
- Lakeflow pipelines materialize Bronze and Silver tables.
- The dbt job builds and tests Gold data products.
- Databricks is the execution environment and system of record for analytical data.

## 1. Environment and promotion strategy

The project uses separate Unity Catalog catalogs for each environment:

| Environment | Catalog | Purpose |
| --- | --- | --- |
| Development | `mdc_dev` | Feature integration and development testing |
| QA  | `mdc_qa` | Promotion validation in an isolated environment |
| Production | `mdc_prod` | Reserved for a future production deployment |

Each catalog contains the `bronze`, `silver`, and `gold` schemas. Raw provider files are stored in the `bronze.raw_market_data` Volume.

### Branch and promotion workflow

The agreed promotion workflow is:

```text
feature/*
    |
    | Pull request (CI validation)
    v
dev
    |
    | Manual Databricks deployment
    | Integration and validation against mdc_dev
    |
    | Promotion pull request (CI validation)
    v
qa
    |
    | CI validation on merge
    | Manual Databricks deployment
    v
mdc_qa
```

- Feature work is performed on dedicated feature branches.
- Pull requests into dev trigger GitHub Actions CI validation.
- Changes merged into dev are deployed manually using the development Databricks identity and validated against mdc_dev.
- A separate promotion pull request moves validated dev changes into qa.
- Pull requests into qa and pushes to qa trigger CI validation.
- QA resources are deployed manually using the dedicated mdc-qa-deployer service principal.
- Automated Databricks deployment through GitHub Actions is planned but not yet implemented.

The intended deployment trigger is the `qa` branch, not every feature branch or every change merged into `dev`.

## 2. Databricks authentication and permissions

### QA deployment identity

A dedicated Databricks service principal, `mdc-qa-deployer`, was created for QA deployment and job execution.

- Authentication: Databricks OAuth machine-to-machine (M2M).
- The client ID and client secret are supplied through environment variables during deployment.
- The secret is not stored in the repository or documented here.
- The service principal has the workspace access and Unity Catalog privileges required to deploy and execute the QA resources.
- The service principal has access to the `alpaca` secret scope so the Alpaca ingestion job can retrieve its API credentials.

The QA service principal is granted access to the QA catalog and schemas, the raw Volume, and the SQL warehouse used by dbt. It is not granted access to the development or production catalogs.

### QA reader access

An account-level Unity Catalog group, `mdc_qa_readers`, was created for human read-only access to QA data. The user's account was added to this group.

The group has:

- `USE CATALOG` on `mdc_qa`.
- `USE SCHEMA` on the `bronze`, `silver`, and `gold` schemas.
- `SELECT` on each schema, inherited by its current and future tables and views.

After the grants were applied, the user refreshed the Databricks page and successfully queried the QA Bronze tables.

### Switching Databricks profiles and verifying access

Use the personal `MDP` CLI profile for development work and the `mdc-qa-deployer` OAuth M2M identity for QA deployment. These identities serve different purposes and should not be mixed.

#### Development: personal `MDP` profile

Before working with the dev target, remove any QA service-principal environment variables from the current WSL shell. Environment variables can take precedence over the CLI profile and cause a command intended for dev to run as the QA service principal.

```bash
unset DATABRICKS_CLIENT_ID
unset DATABRICKS_CLIENT_SECRET
unset DATABRICKS_AUTH_TYPE
unset DATABRICKS_HOST
```

Confirm the personal profile and test the workspace connection:

```bash
databricks auth describe --profile MDP
databricks current-user me --profile MDP
```

Confirm that the reported user is the personal account (`eric.r.dyke@gmail.com`) and that the host is the expected Databricks workspace.

Validate and inspect the dev bundle before deploying:

```bash
databricks bundle validate -t dev --profile MDP
databricks bundle plan -t dev --profile MDP
```

Review the plan for unexpected resource creation, changes, or deletions. If the plan is expected, deploy:

```bash
databricks bundle deploy -t dev --profile MDP
databricks bundle summary -t dev --profile MDP
```

The summary should show the expected dev resources and the dev workspace deployment path:

```text
/Workspace/Users/eric.r.dyke@gmail.com/.bundle/market-data-comparison/dev
```

#### QA: `mdc-qa-deployer` service principal

For QA deployment, use the OAuth M2M credentials for the dedicated `mdc-qa-deployer` service principal. Set the client ID, authentication type, and workspace host in the shell:

```bash
export DATABRICKS_CLIENT_ID="89483ff3-eb69-4227-8257-8ef04d6985b1"
export DATABRICKS_AUTH_TYPE="oauth-m2m"
export DATABRICKS_HOST="https://dbc-82a27b1c-6768.cloud.databricks.com"
```

The `DATABRICKS_CLIENT_SECRET` must be supplied securely in the shell environment. Do not put the secret in this document, source control, command history, or deployment logs. Do not print it when checking the environment.

Verify that the CLI is using the service principal:

```bash
databricks auth describe
databricks current-user me
```

Confirm that the authenticated identity is `mdc-qa-deployer`, not the personal user, and that the workspace host is correct.

Validate and inspect the QA bundle before deploying:

```bash
databricks bundle validate -t qa
databricks bundle plan -t qa
```

Review the plan. For the initial QA deployment, the expected plan contained seven resource additions and no changes or deletions. For later deployments, compare the plan with the intended resource changes rather than assuming that every deployment should create resources.

When the plan is correct, deploy and inspect the resulting resources:

```bash
databricks bundle deploy -t qa
databricks bundle summary -t qa
```

The QA bundle is deployed under:

```text
/Workspace/Users/eric.r.dyke@gmail.com/.bundle/market-data-comparison/qa
```

#### Switching back from QA to dev

When QA work is complete, remove the service-principal environment variables before using the personal profile again:

```bash
unset DATABRICKS_CLIENT_ID
unset DATABRICKS_CLIENT_SECRET
unset DATABRICKS_AUTH_TYPE
unset DATABRICKS_HOST

databricks auth describe --profile MDP
databricks current-user me --profile MDP
```

Always verify the active identity before running a deployment. A successful authentication check alone is not enough: confirm both the expected user and the intended bundle target (`dev` or `qa`).

#### Deployment verification checklist

For either environment, use this sequence:

1. **Identity:** `databricks auth describe` and `databricks current-user me` show the intended identity and workspace.
2. **Configuration:** `databricks bundle validate -t <target>` succeeds.
3. **Change review:** `databricks bundle plan -t <target>` contains only expected resource changes.
4. **Deployment:** `databricks bundle deploy -t <target>` completes successfully.
5. **Resource summary:** `databricks bundle summary -t <target>` shows the expected jobs, pipelines, and deployment paths.
6. **Execution:** Run the ingestion jobs and pipeline/dbt jobs in dependency order.
7. **Data verification:** Run the environment's validation notebook and confirm that tables and records are in the intended catalog.

Do not rely on the target name alone to select credentials. The bundle target selects environment-specific resource configuration; the CLI profile or OAuth environment variables select the Databricks identity. Verify both before deployment.

## 3. Environment-aware Asset Bundle configuration

The bundle defines `dev` and `qa` targets. The target-specific variables supply the catalog, environment name, and SQL warehouse ID.

- `dev` uses catalog `mdc_dev` and development deployment mode.
- `qa` uses catalog `mdc_qa` and production deployment mode.
- Both targets use the same Databricks workspace and SQL warehouse.
- The QA workspace root is explicitly set to the deploying user's workspace folder so the service principal can deploy to the intended QA bundle location.

The bundle includes the resource definitions under `resources/**/*.yml` and builds the project wheel with `uv build --wheel`.

### Resource inventory

The QA bundle deploys seven resources:

| Resource | Purpose |
| --- | --- |
| `mdc_yahoo_historical` | Yahoo historical ingestion |
| `mdc_alpaca_historical` | Alpaca historical ingestion |
| `bronze_ingestion` | Bronze Lakeflow pipeline job |
| `silver_transformations` | Silver Lakeflow pipeline job |
| `gold_dbt_job` | Gold dbt build |
| `bronze_ingestion` pipeline | Auto Loader ingestion into Bronze |
| `silver_transformations` pipeline | Standardization and SCD2 processing into Silver |

The ingestion jobs write provider data to the environment's `bronze.raw_market_data` Volume. The Bronze and Silver pipelines receive the target catalog through pipeline configuration rather than hardcoding `mdc_dev`.

The Bronze and Silver jobs pass the Databricks job run ID and job start timestamp into the pipeline as run context. The dbt job uses the target catalog and the configured SQL warehouse, and runs:

```bash
dbt build --select gold_market_bars
```

The dbt source definition resolves the Silver source catalog from `target.database`, avoiding a hardcoded development catalog in the model.

## 4. Manual QA deployment

Manual QA deployment and end-to-end testing were completed before implementing GitHub Actions. This separates platform and data correctness from CI/CD automation.

### Deployment

The QA bundle was validated and deployed using the QA service principal.

Deployment result:

- 7 resources created.
- 64 workspace files uploaded.
- 0 resources changed.
- 0 resources deleted.
- 0 resources unchanged.

The deployed bundle is located at:

```text
/Workspace/Users/eric.r.dyke@gmail.com/.bundle/market-data-comparison/qa
```

The QA dbt project was synchronized under the bundle's `files/dbt/market_data_comparison` directory and its workspace path was verified.

### Historical ingestion

Both providers were ingested for trading date `2026-12-18`, using the same eight symbols:

`AAPL`, `MSFT`, `NVDA`, `AMD`, `META`, `AMZN`, `GOOGL`, and `TSLA`.

| Provider | Rows landed | Symbols | Files |
| --- | --- | --- | --- |
| Yahoo | 3,120 | 8   | 1   |
| Alpaca | 3,176 | 8   | 1   |
| **Total** | **6,296** | **8** | **2** |

Both ingestion jobs completed successfully and wrote Parquet files to the QA raw Volume. The Alpaca job successfully accessed its credentials through the configured secret scope.

### Bronze validation

The QA Bronze pipeline completed successfully. Auto Loader processed both provider landing paths and created/populated:

- `mdc_qa.bronze.yahoo_historical_bars`
- `mdc_qa.bronze.alpaca_historical_bars`

The Bronze validation notebook reported:

| Validation | Result |
| --- | --- |
| Total checks | 10  |
| Passed | 10  |
| Failed | 0   |

The checks covered table existence, required columns, metadata population, raw-to-Bronze row-count reconciliation, and extraction-run reconciliation.

Provider counts matched exactly:

- Yahoo: 3,120 raw rows and 3,120 Bronze rows.
- Alpaca: 3,176 raw rows and 3,176 Bronze rows.
- No extraction runs had mismatched row counts.

### Silver validation

The QA Silver pipeline completed successfully and created/populated `mdc_qa.silver.silver_market_bars`.

The Silver validation notebook reported:

| Validation | Result |
| --- | --- |
| Total checks | 28  |
| Passed | 28  |
| Failed | 0   |

Key results:

- 6,296 current observations: 3,176 Alpaca and 3,120 Yahoo.
- Eight symbols present for each provider.
- No incomplete or duplicate current business keys.
- All 6,296 initial SCD2 versions were current; no historical versions existed on the initial load.
- SCD2 sequence values, ingestion/job lineage, and source-file lineage were populated.
- Timestamp conversions, derived timestamp/session fields, quality fields, and rescued-data consistency checks passed.
- The standardized intermediate source remained a temporary view rather than a persisted intermediate table.

### Gold dbt build and validation

The QA Gold dbt job completed:

```text
dbt build --select gold_market_bars
```

The job used dbt Core 1.12.8 and dbt-databricks 1.13.2.

| Build result | Count |
| --- | --- |
| Gold models built | 1   |
| Data tests | 7   |
| Total operations | 8   |
| Passed | 8   |
| Warnings | 0   |
| Errors | 0   |

The model `mdc_qa.gold.gold_market_bars` was created successfully. All seven tests passed, covering provider/symbol coverage, schema contract, unique grain, and non-null business-key fields.

The separate Gold validation notebook reported:

| Validation | Result |
| --- | --- |
| Total checks | 13  |
| Passed | 13  |
| Failed | 0   |

Gold validation confirmed:

- Gold contains exactly the expected contract columns and no unexpected columns.
- Operational ingestion and SCD2 metadata are excluded.
- Gold has 6,296 rows, matching current Silver.
- Provider-level counts and provider/symbol coverage match Silver.
- Business keys are non-null and unique.
- Every current Silver contract record is represented in Gold.
- No additional or altered contract records exist in Gold.

Manual QA results therefore include 10 Bronze checks, 28 Silver checks, 8 successful dbt build/test operations, and 13 Gold validation checks.

## 5. Development deployment re-verification

After QA passed, the development target was redeployed to verify that the environment-aware changes did not break the existing dev deployment.

Authentication was switched back to the user's personal `MDP` Databricks CLI profile. The QA service-principal environment variables were unset.

The following command succeeded:

```bash
make bundle-validate
```

The bundle resolved the expected dev deployment path:

```text
/Workspace/Users/eric.r.dyke@gmail.com/.bundle/market-data-comparison/dev
```

The following command also succeeded:

```bash
make bundle-deploy
```

Deployment result:

- 2 resources changed: Bronze and Silver pipelines.
- 5 resources unchanged.
- 0 resources created.
- 0 resources deleted.
- 32 workspace files uploaded.

Both dev historical ingestion jobs were then rerun successfully for `2026-12-18`:

| Provider | Rows landed | Symbols | Files |
| --- | --- | --- | --- |
| Yahoo | 3,120 | 8   | 1   |
| Alpaca | 3,176 | 8   | 1   |
| **Total** | **6,296** | **8** | **2** |

The files were written to the expected `mdc_dev` raw Volume paths with new ingestion run IDs.

**Development verification is in progress.** The ingestion jobs have passed. The dev Bronze pipeline and subsequent Bronze/Silver/Gold validation sequence have not yet been completed as part of this re-verification.

## 6. GitHub Actions implementation

GitHub Actions CI has been implemented and successfully executed. Databricks deployment automation remains planned; both dev and QA deployments currently use the manual deployment procedures documented above.

### CI workflow

The workflow is defined in `.github/workflows/ci.yml`.

It runs on:
- Pull requests targeting `dev` or `qa`.
- Pushes to `dev` or `qa`.

The workflow contains two independent jobs.

**Python quality and tests**
- Install Python 3.12 and project dependencies using `uv`.
- Run Ruff lint checks.
- Verify Ruff formatting.
- Execute the pytest suite.
- Build the Python wheel.

**dbt project validation**
- Install dbt Core 1.12.8 and dbt-databricks 1.13.2.
- Generate a temporary dbt profile using GitHub Actions repository variables for the Databricks workspace and SQL warehouse.
- Parse the dbt project against both the `dev` and `qa` targets.

The dbt parsing checks validate project configuration without connecting to Databricks or executing models.

CI does not deploy Databricks resources or modify analytical data. It does not currently perform authenticated Databricks Asset Bundle validation.

### Databricks deployment automation (planned)

Databricks deployment remains a separate concern from CI validation.

The next objective is to implement GitHub Actions deployment workflows that reproduce the manual deployment procedures already validated.

Planned capabilities include:

- Automated dev deployment using a dedicated development deployment identity.
- Automated QA deployment using the existing `mdc-qa-deployer` service principal.
- Secure authentication using GitHub Environment configuration and Databricks OAuth or workload identity federation.
- Databricks Asset Bundle validation, change review, and deployment.
- Deployment status reporting through GitHub Actions.

The QA deployment workflow should run only after changes are promoted to the `qa` branch. Feature-branch pull requests and changes merged into `dev` must not trigger QA deployment.

Credentials must not be stored in repository files, committed configuration, or workflow logs.

## 7. Completion criteria

- [x] Environment-aware `dev` and `qa` bundle targets are configured.
- [x] Databricks resources use the target catalog rather than hardcoded development catalog names.
- [x] dbt source configuration resolves the target catalog dynamically.
- [x] QA service principal and required permissions are configured.
- [x] QA secret-scope access is configured for Alpaca ingestion.
- [x] QA bundle validates and deploys successfully.
- [x] Yahoo and Alpaca historical ingestion succeeds in QA.
- [x] QA Bronze pipeline and validation pass.
- [x] QA Silver pipeline and validation pass.
- [x] QA Gold dbt build and tests pass.
- [x] QA Gold contract validation passes.
- [x] Dev bundle validates and redeploys successfully after QA changes.
- [x] Yahoo and Alpaca historical ingestion succeeds after the dev redeployment.
- [ ] Complete dev Bronze, Silver, and Gold execution and validation after redeployment.
- [x] Implement GitHub Actions CI for pull requests targeting `dev` and `qa`.
- [x] Implement GitHub Actions CI for pushes to `dev` and `qa`.
- [x] Validate Python linting, formatting, tests, and wheel builds in CI.
- [x] Validate dbt project parsing for both `dev` and `qa` targets.
- [ ] Configure GitHub deployment environments and authentication for Databricks.
- [ ] Implement automated GitHub Actions deployment to `dev`.
- [ ] Implement automated GitHub Actions deployment to `qa`.
- [ ] Verify automated Databricks deployments through GitHub Actions.

## 8. Implementation results and remaining work

The manual QA deployment demonstrates that the same environment-aware bundle can deploy the seven Databricks resources into `mdc_qa`, execute the complete provider-ingestion-to-Gold workflow, and validate the resulting data products.

The QA data checks and dbt build/test operations all passed. The development bundle was subsequently redeployed successfully, and both development ingestion jobs produced the expected 6,296 rows.

GitHub Actions CI is now implemented and successfully validates Python quality, tests, wheel builds, and dbt parsing for both environment targets.

The remaining work is to finish dev end-to-end re-verification and implement automated Databricks deployment through GitHub Actions. Until deployment automation is complete, dev and QA deployments continue to use the documented manual procedures.
