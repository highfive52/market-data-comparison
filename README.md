# Market Data Comparison

A Databricks lakehouse project that combines structured financial market data with unstructured SEC company filings. The platform ingests and models historical stock data, processes financial documents, and makes both available through an interactive Streamlit application.

The project demonstrates modern data engineering and analytics engineering practices using Databricks, Delta Lake, dbt, AI Search, and retrieval-augmented generation (RAG).

## Overview

The platform supports two complementary data workflows.

**Market Data Analytics**

Ingest historical stock bars from Yahoo Finance and Alpaca, transform them into analytical data products, and explore market activity through interactive dashboards.

**SEC Filing Research**

Ingest SEC company filings, convert documents into structured content, extract narrative and financial table information, and make the resulting corpus searchable through Databricks AI Search. A retrieval and answer-generation workflow allows users to ask natural-language questions and inspect supporting filing evidence.

Both workflows are accessible through a unified Streamlit application.

## Live Application

Explore the deployed Streamlit application:

**[Market Data Comparison](https://market-data-comparison-hqoyrkdpnmh2rkkaf9agse.streamlit.app/)**

The application provides interactive market data analytics, provider comparisons, cross-symbol analysis, and SEC filing research powered by Databricks AI Search and Model Serving.

## Features

### Market Data Analytics

- Historical market data ingestion using Yahoo Finance and Alpaca.
- Databricks Bronze and Silver data processing pipelines.
- dbt-based Gold analytical modeling.
- Provider comparison and cross-symbol analysis.
- Interactive market data exploration through Streamlit.
- Reusable Python connectors and ingestion services.

### SEC Filing Research

- SEC EDGAR filing discovery and ingestion.
- Support for company 10-K and 10-Q filings.
- Original filing document storage in Databricks Volumes.
- Document conversion and structural analysis using Docling.
- Narrative chunking using Docling HybridChunker.
- Financial table extraction and row-level retrieval records.
- Unified SEC retrieval corpus in Databricks.
- Databricks AI Search with hybrid retrieval and managed embeddings.
- Metadata filtering to refine searches by ticker and filing type.
- Model Serving integration for answer generation.
- Retrieved evidence displayed alongside synthesized answers in Streamlit.

### Application and Platform

- Unified Streamlit application for market analytics and SEC research.
- Databricks SQL connectivity for analytical data access.
- Databricks AI Search connectivity for SEC retrieval.
- Python package organized around connectors, ingestion, processing, and jobs.
- Databricks Asset Bundles for resource deployment.
- Separate development and QA Databricks environments.
- GitHub pull request workflow for environment promotion.
- Automated tests for connectors, ingestion services, and application smoke testing.

## Architecture

The platform combines structured and unstructured data engineering workflows on Databricks.

### 1. Structured market data

```text
 Yahoo Finance       Alpaca
       |                |
       +-------+--------+
               |
               v
        Python Connectors
               |
               v
       Databricks Ingestion
               |
               v
          Bronze Layer
               |
               v
          Silver Layer
               |
               v
        dbt Gold Models
               |
               v
      Analytical Data Products
               |
               v
            Streamlit
```

The market data workflow uses a layered lakehouse architecture. Source data is ingested into Bronze, transformed into Silver, and modeled into consumer-facing Gold data products using dbt.

### 2. SEC filing research

```text
            SEC EDGAR
                |
                v
         Filing Ingestion
                |
                v
        Original Documents
         Databricks Volume
                |
                v
         Docling Conversion
                |
                v
        Content Extraction
           /         \
          v           v
      Narrative     Financial
       Chunking      Tables
          |           |
          +-----+-----+
                |
                v
        SEC Retrieval Corpus
                |
                v
        Databricks AI Search
                |
                v
         Hybrid Retrieval
                |
                v
         Databricks Model
             Serving
                |
                v
             Streamlit
```

The SEC workflow transforms filing documents into searchable retrieval records. Narrative chunks and extracted financial table records are combined into a unified corpus, indexed using Databricks AI Search, and retrieved to support natural-language research.

The application applies metadata filters, such as ticker and filing type, alongside semantic and lexical retrieval. Retrieved evidence is made available to users with the generated answer.

### 3. Application

The Streamlit application provides a single interface to the platform:

- Connection Status
- Market Data Explorer
- Provider Comparison
- Cross-Symbol Analysis
- SEC Filing Research

Market analytics use Databricks SQL, while SEC research uses AI Search for retrieval and Model Serving for answer generation.

## Technology Stack

| Area | Technologies |
|---|---|
| Lakehouse platform | Databricks, Unity Catalog |
| Storage and tables | Delta Lake, Databricks Volumes |
| Data engineering | Python, PySpark |
| Market data providers | Yahoo Finance, Alpaca |
| Financial document source | SEC EDGAR |
| Document processing | Docling |
| Chunking | Docling HybridChunker |
| Transformation | Databricks Lakeflow pipelines |
| Analytics engineering | dbt, dbt-databricks |
| Search and retrieval | Databricks AI Search, hybrid search |
| Embeddings | Databricks managed embeddings |
| Answer generation | Databricks Model Serving |
| Application | Streamlit |
| Python tooling | uv |
| Deployment | Databricks Asset Bundles |
| Source control | Git, GitHub |
| Testing | pytest |

## Repository Structure

```text
market-data-comparison/
├── databricks.yml
├── Makefile
├── pyproject.toml
├── uv.lock
│
├── src/
│   └── market_data_comparison/
│       ├── config/
│       ├── connectors/
│       │   ├── alpaca.py
│       │   ├── sec.py
│       │   └── yahoo.py
│       ├── ingestion/
│       │   └── sec/
│       ├── jobs/
│       │   ├── alpaca_historical.py
│       │   ├── sec_document_processing.py
│       │   ├── sec_filings.py
│       │   └── yahoo_historical.py
│       └── processing/
│           └── sec/
│               ├── chunking.py
│               ├── docling_service.py
│               └── table_extraction.py
│
├── pipelines/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── resources/
│   ├── jobs/
│   └── pipelines/
│
├── dbt/
│   └── market_data_comparison/
│       └── models/
│           ├── gold/
│           └── sources.yml
│
├── notebooks/
│   ├── exploratory/
│   └── validation/
│
├── streamlit/
│   ├── app.py
│   ├── connection.py
│   ├── data.py
│   ├── pages/
│   └── sec/
│       ├── retrieval.py
│       └── synthesis.py
│
├── tests/
│   ├── connectors/
│   ├── ingestion/
│   ├── jobs/
│   └── test_smoke.py
│
├── scripts/
│
└── docs/
    ├── development/
    ├── features/
    │   └── sec_edgar_rag.md
    ├── project_plan.md
    └── run_book.md
```

## Development and Deployment

### Local development

The project uses `uv` for Python dependency and environment management.

Prerequisites:

- Python 3.12
- [uv](https://docs.astral.sh/uv/)
- Git
- Databricks CLI
- Access to the required Databricks workspaces and resources

Clone the repository:

```bash
git clone https://github.com/<your-github-username>/market-data-comparison.git
cd market-data-comparison
```

Install dependencies:

```bash
uv sync
```

Configure the required Databricks credentials and application environment variables using the provided example configuration. Keep secrets out of source control.

### Run Streamlit

Configure `streamlit/.env` with the required Databricks connection settings.

Start the application:

```bash
uv run streamlit run streamlit/app.py
```

### Databricks deployment

The project uses Databricks Asset Bundles to define and deploy supported workspace resources.

The deployment workflow separates development and QA environments:

```text
       GitHub dev branch
               |
               v
        Databricks dev
        Deploy and test
               |
               v
         Pull Request
            dev -> qa
               |
               v
        GitHub qa branch
               |
               v
         Databricks qa
        Deploy and validate
```

Changes are developed and validated in the development environment before being promoted through a GitHub pull request. Merging into the QA branch triggers deployment of the corresponding resources to the QA Databricks environment.

This provides an environment-based promotion workflow with source control and review between development and QA.

## Testing and Validation

The repository includes automated tests for:

- Market data provider connectors.
- SEC filing discovery and ingestion.
- SEC document processing services.
- Job-level ingestion behavior.
- Application smoke testing.

Additional notebooks and SQL/dbt tests support validation of data processing, transformation, and analytical data products.

Run the automated test suite:

```bash
uv run pytest
```

## Documentation

The repository includes implementation and operational documentation.

| Document | Description |
|---|---|
| `docs/project_plan.md` | Project objectives, implementation roadmap, and overall progress |
| `docs/run_book.md` | Operational instructions and deployment guidance |
| `docs/features/sec_edgar_rag.md` | SEC filing ingestion, document processing, retrieval, and RAG implementation |
| `docs/development/` | Phase-by-phase implementation notes and technical decisions |

## Project Status

The initial implementation is complete, with both primary workflows operating through the Streamlit application.

| Capability | Status |
|---|---|
| Yahoo Finance historical ingestion | Implemented |
| Alpaca historical ingestion | Implemented |
| Bronze and Silver market data processing | Implemented |
| dbt Gold market data modeling | Implemented |
| Market analytics in Streamlit | Implemented |
| SEC filing ingestion | Implemented |
| Document conversion and chunking | Implemented |
| Financial table extraction | Implemented |
| SEC retrieval corpus | Implemented |
| Databricks AI Search indexing and retrieval | Implemented |
| Model Serving answer generation | Working |
| SEC research in Streamlit | Implemented |
| Development Databricks deployment | Working |
| GitHub dev-to-QA promotion | Working |

The project plan documents completed work and identifies opportunities for further enhancements.

## Design Principles

- **Databricks-native capabilities:** Prefer managed platform capabilities over unnecessary custom infrastructure.
- **Layered data architecture:** Separate ingestion, refinement, and analytical data products.
- **Clear ownership boundaries:** Keep responsibilities distinct across Python ingestion, Lakeflow pipelines, dbt transformations, AI Search, and the application.
- **Structured and unstructured data:** Demonstrate both conventional analytical modeling and document-based retrieval.
- **Evidence-based research:** Make supporting filing content accessible alongside generated answers.
- **Environment separation:** Validate changes in development before promoting them to QA.
- **Incremental delivery:** Implement and validate capabilities in documented phases.

## Disclaimer

This is an educational and portfolio project. Market data and SEC filing research are provided for demonstration purposes and should not be considered investment advice.
