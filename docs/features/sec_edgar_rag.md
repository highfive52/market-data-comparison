# SEC EDGAR Filing Research — Design & Implementation Plan

**Project:** `market-data-comparison`
**Feature branch:** `feature/sec-edgar-rag`
**Platform:** Databricks Lakehouse
**Primary Technologies:** Python, SEC EDGAR APIs, Unity Catalog Volumes, Delta Lake, Docling, Databricks AI Search, Model Serving, Streamlit
**Status:** Planned
**Target environments:** `mdc_dev`, `mdc_qa` (production reserved)

---

## 1. Objective

Extend the existing Market Data Comparison project with a retrieval-augmented generation (RAG) capability for researching SEC company filings.

The feature will ingest SEC filings for the project's eight default stock symbols, preserve original filing documents, extract and chunk document content, index the chunks for semantic retrieval, and expose a conversational research interface through the existing Streamlit application.

The initial implementation will focus on the latest available annual and quarterly filings:

- Latest 10-K for each company.
- Latest 10-Q for each company.
- Primary filing document only; exhibits are deferred.

The initial target is approximately 16 filings, subject to filing availability.

The goal is to demonstrate an end-to-end document ingestion and retrieval architecture using Databricks-native capabilities wherever practical.

## 2. Architectural principles

The feature follows these principles:

1. **Reuse existing SEC integration work.** Adapt the SEC client, filing discovery service, and filing models from the original `market-data-platform` project rather than rebuilding the connector.
2. **Databricks-native storage and persistence.** Use Unity Catalog Volumes for original documents and Delta tables for filing metadata and extracted chunks.
3. **Preserve source documents.** Original SEC filings are immutable source artifacts. Processing changes should not require downloading the original documents again.
4. **Bronze contains traceable source-derived content.** Filing metadata and extracted document chunks are stored in Bronze, with source identity and processing lineage.
5. **Separate ingestion from document processing.** SEC discovery and downloading should be independent of Docling extraction and chunking.
6. **Keep AI Search as a serving asset.** The search index is derived from the Bronze chunk table and can be rebuilt independently.
7. **Keep the RAG application separate from the Streamlit UI.** Retrieval, prompt construction, and LLM inference belong in the RAG application; Streamlit provides the user interface.
8. **Keep market data and SEC research as independent analytical domains.** The new feature should not alter the existing market-data ingestion or Gold contracts.
9. **Start with manual execution.** Automated orchestration is deferred until the feature is working and its operational requirements are understood.

## 3. High-level architecture

```text
SEC EDGAR APIs
      |
      v
SEC Connector
      |
      v
Filing Discovery Service
      |
      v
Filing Download Service
      |
      +--------------------------+
      |                          |
      v                          v
Unity Catalog Volume       Bronze: sec_filings
Original HTML              One record per filing
      |
      v
Docling Extraction
      |
      v
Section-aware Chunking
      |
      v
Bronze: sec_filing_chunks
One record per chunk
      |
      v
Databricks AI Search
      |
      v
RAG Application
Retrieval + Prompt + LLM
      |
      v
Model Serving Endpoint
      |
      v
Existing Streamlit Application
SEC Filing Research page
```

## 4. Source code organization

The existing project package is `market_data_comparison`. The SEC implementation will follow its existing conventions.

Proposed structure:

```text
src/
└── market_data_comparison/
    ├── __init__.py
    ├── config/
    │   └── __init__.py
    ├── connectors/
    │   ├── __init__.py
    │   ├── alpaca.py
    │   ├── yahoo.py
    │   └── sec.py
    ├── ingestion/
    │   ├── __init__.py
    │   └── sec/
    │       ├── __init__.py
    │       ├── models.py
    │       ├── filing_service.py
    │       └── document_service.py
    └── jobs/
        ├── __init__.py
        ├── alpaca_historical.py
        ├── yahoo_historical.py
        └── sec_filings.py
```

### Module responsibilities

| Module | Responsibility |
|---|---|
| `connectors/sec.py` | SEC HTTP communication, ticker/CIK resolution, submissions retrieval, document downloads |
| `ingestion/sec/models.py` | Filing metadata contract and related data models |
| `ingestion/sec/filing_service.py` | Filing discovery, selection, and metadata normalization |
| `ingestion/sec/document_service.py` | Download, checksum, and original document persistence |
| `jobs/sec_filings.py` | Coordinates discovery, downloading, and filing metadata persistence |

The SEC connector should follow the existing `connectors/alpaca.py` and `connectors/yahoo.py` conventions.

### Reuse from the original market-data-platform project

The original repository contains SEC-specific work under `src/mdp/ingestion`.

| Original component | Decision |
|---|---|
| `providers/sec_client.py` | Adapt into `connectors/sec.py` |
| `services/sec_filing_service.py` | Reuse and extend filing discovery |
| `SecFiling` model | Adapt into the new SEC models |
| `services/sec_service.py` | Adapt document download and persistence responsibilities |
| `commands/sec.py` | Use as a reference for job coordination |
| `manifest.py` | Reuse run-tracking concepts where useful |

Do not transplant the original platform's infrastructure dependencies.

Specifically, leave behind Kafka integration, S3 `ObjectStorage`, local Spark bootstrap, market-data-specific contracts, and unrelated Delta infrastructure.

## 5. Storage and data model

### 5.1 Unity Catalog Volume

Original filing documents will be stored in a Unity Catalog Volume.

Development location:

```text
/Volumes/mdc_dev/sec/raw_files/
```

Proposed directory structure:

```text
raw_files/
  cik=0000320193/
    form=10-K/
      accession=<accession_number>/
        filing.html
    form=10-Q/
      accession=<accession_number>/
        filing.html
```

The original SEC document is preserved without replacing it with extracted or chunked content.

A separate processed-files directory may be introduced later if retaining Docling intermediate artifacts proves useful.

### 5.2 Bronze table: `mdc_dev.bronze.sec_filings`

**Grain:** One record per SEC filing.

This table is the filing inventory and processing-status record.

Proposed columns:

| Column | Description |
|---|---|
| `cik` | SEC Central Index Key |
| `ticker` | Project stock symbol |
| `company_name` | Company name |
| `accession_number` | SEC filing accession number |
| `filing_type` | 10-K or 10-Q |
| `filing_date` | Filing date |
| `period_of_report` | Reporting period |
| `primary_document` | Primary filing document filename |
| `document_url` | SEC source URL |
| `source_file_path` | Unity Catalog Volume path |
| `source_checksum` | SHA-256 checksum |
| `downloaded_at_utc` | Download timestamp |
| `processing_status` | Filing processing status |
| `processing_error` | Error information when applicable |
| `ingestion_run_id` | Ingestion run identifier |
| `ingested_at_utc` | Metadata ingestion timestamp |

Initial processing states:

- `DISCOVERED`
- `DOWNLOADED`
- `PROCESSED`
- `FAILED`

Download and processing failures should be distinguishable. A successfully downloaded filing should not be marked as failed merely because a later Docling operation fails.

The table should support idempotent ingestion and provide visibility into the state of each filing.

### 5.3 Bronze table: `mdc_dev.bronze.sec_filing_chunks`

**Grain:** One record per extracted document chunk.

This table contains source-derived document content and the metadata necessary for retrieval and citation.

Proposed columns:

| Column | Description |
|---|---|
| `chunk_id` | Deterministic chunk identifier |
| `cik` | SEC company identifier |
| `ticker` | Stock symbol |
| `company_name` | Company name |
| `accession_number` | Filing identifier |
| `filing_type` | 10-K or 10-Q |
| `filing_date` | Filing date |
| `period_of_report` | Reporting period |
| `section_title` | Section heading |
| `section_path` | Document section hierarchy |
| `chunk_index` | Chunk position within section/document |
| `chunk_text` | Extracted text |
| `source_file_path` | Original document path |
| `source_checksum` | Original document checksum |
| `processing_version` | Extraction/chunking configuration identity |
| `docling_version` | Docling version |
| `ingestion_run_id` | Processing run identifier |
| `ingested_at_utc` | Processing timestamp |

The original document text will not be stored as one giant row-level field. Instead, Docling will extract structured content and the chunking process will create manageable, independently retrievable records.

### 5.4 Chunking strategy

Initial chunking configuration:

- Target size: approximately 600 tokens.
- Overlap: approximately 80 tokens.
- Preserve section headings and hierarchy.
- Preserve paragraph context.
- Retain relevant table content where extraction supports it.
- Avoid splitting content arbitrarily across unrelated sections.

These are starting values, not permanent design constraints. Retrieval quality will determine whether they need adjustment.

### 5.5 Processing identity and idempotency

Filing identity:

```text
CIK + accession_number + primary_document
```

Source artifact identity:

```text
source_checksum
```

Processing identity should account for:

```text
source_checksum
+ Docling version
+ extraction configuration
+ chunking configuration
```

Chunk identity should be deterministic for a given processing version and source document.

This allows the original document to remain unchanged while supporting new extraction or chunking versions.

Initially, the AI Search index will contain only the approved current processing version for each filing. Historical processing versions can remain in Delta for traceability and comparison.

## 6. Document processing

Docling will be used to extract structured content from the original SEC filing documents.

Expected processing stages:

1. Read the original filing from the Unity Catalog Volume.
2. Parse the HTML document.
3. Extract headings, paragraphs, and tables.
4. Preserve section hierarchy and relevant document metadata.
5. Generate section-aware text chunks.
6. Attach filing identity and source lineage to every chunk.
7. Write the resulting records to `bronze.sec_filing_chunks`.
8. Update the filing's processing status in `bronze.sec_filings`.

The extraction process should be independently rerunnable without repeating SEC discovery or document downloads.

Docling execution environment and dependency compatibility with the Databricks runtime must be validated before implementation is finalized.

## 7. Databricks AI Search

Create an AI Search index over:

```text
mdc_dev.bronze.sec_filing_chunks
```

The index should support semantic retrieval using chunk text and useful filing metadata.

Metadata should allow retrieval to be filtered by:

- Ticker.
- Filing type.
- Filing date.
- Reporting period.
- Accession number.

The initial implementation will use a Delta Sync index, subject to workspace feature availability and compatibility.

The index is a derived serving asset, not the authoritative storage layer. Delta remains the source of truth.

The index should be rebuildable from the approved records in `sec_filing_chunks`.

## 8. RAG application

The RAG application will coordinate the question-answering process.

Expected request flow:

1. Receive a user question and optional ticker/filing filters.
2. Generate the query embedding using the selected embedding model.
3. Retrieve relevant chunks from Databricks AI Search.
4. Assemble a grounded prompt containing the retrieved content.
5. Invoke the selected LLM.
6. Return the answer with source citations.

The application should not answer filing-specific questions using unsupported assumptions or uncited general knowledge.

### Citation requirements

Answers should include enough information to identify the source:

- Ticker.
- Company name.
- Filing type.
- Filing date.
- Reporting period.
- Section title.
- SEC filing URL.
- Accession number.

Where practical, include the relevant chunk or source reference.

The RAG application should be exposed through a Databricks Model Serving endpoint. The endpoint represents the RAG application, not merely a standalone LLM.

Model, embedding, and serving implementation choices will be validated against available Databricks workspace capabilities before being committed.

## 9. Streamlit integration

Add a new page to the existing Streamlit application:

**SEC Filing Research**

Expected capabilities:

- Ask natural-language questions about company filings.
- Select or filter by ticker.
- Filter by filing type.
- Display grounded answers.
- Show supporting filing citations.
- Provide links to the original SEC filings.
- Identify the filing and section supporting each retrieved passage.

The new page should use the RAG endpoint rather than implementing retrieval or prompt construction directly in Streamlit.

Existing market-data pages and functionality should remain unchanged.

## 10. Environment and deployment strategy

Follow the existing MDC multi-environment structure:

| Environment | Catalog | Purpose |
|---|---|---|
| Development | `mdc_dev` | Feature development and validation |
| QA | `mdc_qa` | Integration and deployment validation |
| Production | `mdc_prod` | Reserved |

Volume paths, table names, endpoint configuration, and index names should be environment-aware.

The implementation should follow existing Databricks Asset Bundle and CI/CD conventions.

Do not assume that every AI Search, model-serving, or foundation-model capability is available in the current Databricks Free Edition workspace. Validate entitlements, model availability, and potential usage costs before building those dependencies into the deployment workflow.

## 11. Implementation milestones

### M0 — Design and architecture

**Status:** In progress

- [x] Create feature branch `feature/sec-edgar-rag`.
- [x] Establish SEC RAG as a separate feature within the existing MDC project.
- [x] Agree on original filing storage in Unity Catalog Volumes.
- [x] Agree on filing-level and chunk-level Bronze tables.
- [x] Agree on AI Search indexing of Bronze chunks.
- [x] Identify reusable SEC implementation in the original project.
- [x] Establish proposed package structure.
- [ ] Commit this implementation document.
- [ ] Validate Databricks AI Search and Model Serving availability.

**Exit criteria:** Design decisions and implementation boundaries documented.

### M1 — SEC connector and filing discovery

- [ ] Inspect existing MDC connector conventions.
- [ ] Adapt the original `SecClient`.
- [ ] Implement SEC User-Agent configuration.
- [ ] Implement appropriate rate limiting and retry behavior.
- [ ] Adapt SEC ticker-to-CIK resolution.
- [ ] Adapt filing metadata models.
- [ ] Implement latest 10-K and 10-Q discovery.
- [ ] Validate filing discovery for all eight default symbols.
- [ ] Add unit tests using representative SEC API responses.

**Exit criteria:** Local execution can discover the expected filings and return normalized metadata without requiring Databricks storage.

### M2 — Original filing downloads and Volume landing

- [ ] Adapt the original document download service.
- [ ] Implement deterministic Volume paths.
- [ ] Implement document checksums.
- [ ] Implement download idempotency.
- [ ] Validate downloaded HTML documents.
- [ ] Implement environment-aware Volume configuration.
- [ ] Test successful downloads and failure handling.

**Exit criteria:** Original filing documents are stored in the development Volume and can be identified by accession number and checksum.

### M3 — Filing inventory and Bronze metadata

- [ ] Create `mdc_dev.bronze.sec_filings`.
- [ ] Implement filing metadata persistence.
- [ ] Implement filing-level idempotency.
- [ ] Track download and processing status.
- [ ] Preserve ingestion run lineage.
- [ ] Validate the initial filing inventory.

**Exit criteria:** One authoritative inventory record exists per discovered filing, with source path, checksum, and processing status.

### M4 — Docling extraction and chunking

- [ ] Validate Docling runtime compatibility.
- [ ] Implement document extraction.
- [ ] Preserve section hierarchy.
- [ ] Implement section-aware chunking.
- [ ] Generate deterministic chunk identifiers.
- [ ] Implement processing-version metadata.
- [ ] Create `mdc_dev.bronze.sec_filing_chunks`.
- [ ] Persist extracted chunks.
- [ ] Update filing processing status.
- [ ] Validate extracted content against original documents.

**Exit criteria:** Filing documents produce traceable, section-aware chunk records in Bronze.

### M5 — Databricks AI Search

- [ ] Validate AI Search availability and permissions.
- [ ] Select embedding model.
- [ ] Create Delta Sync index.
- [ ] Configure indexed text and metadata fields.
- [ ] Implement retrieval filters.
- [ ] Test semantic retrieval using representative filing questions.
- [ ] Evaluate retrieval relevance and citation metadata.

**Exit criteria:** Relevant filing chunks can be retrieved from the index with sufficient metadata to identify their source.

### M6 — RAG application and Model Serving

- [ ] Select LLM and embedding configuration.
- [ ] Implement retrieval orchestration.
- [ ] Implement grounded prompt construction.
- [ ] Implement LLM inference.
- [ ] Implement source citation generation.
- [ ] Validate answer grounding and failure behavior.
- [ ] Deploy the RAG application through Model Serving.
- [ ] Test endpoint requests and responses.

**Exit criteria:** A deployed endpoint accepts research questions and returns grounded answers with filing citations.

### M7 — Streamlit integration

- [ ] Add SEC Filing Research page.
- [ ] Implement question input.
- [ ] Implement ticker and filing filters.
- [ ] Connect to the RAG endpoint.
- [ ] Display answers and source citations.
- [ ] Provide original SEC filing links.
- [ ] Validate existing application functionality remains unchanged.

**Exit criteria:** Users can research SEC filings through the existing Streamlit application.

### M8 — QA integration and validation

- [ ] Deploy SEC feature resources to QA.
- [ ] Validate environment-specific Volume and table paths.
- [ ] Validate AI Search and Model Serving configuration.
- [ ] Validate Streamlit integration against QA.
- [ ] Test failure handling and repeat ingestion.
- [ ] Document deployment and operational procedures.
- [ ] Update the main project plan.

**Exit criteria:** The SEC Filing Research feature works end-to-end in QA without disrupting existing market-data functionality.

## 12. Testing strategy

Testing will be performed at several levels.

**Unit testing**
- SEC API response parsing.
- CIK resolution.
- Filing selection.
- Metadata normalization.
- Checksum calculation.
- Chunk identity generation.
- Error handling and retry behavior.

**Integration testing**
- SEC API access.
- Original document downloads.
- Unity Catalog Volume writes.
- Bronze metadata persistence.
- Docling extraction.
- Bronze chunk persistence.
- AI Search indexing and retrieval.
- RAG endpoint inference.

**End-to-end validation**

Representative questions should test retrieval and answer quality, for example:

- What were Apple's primary risk factors in its latest 10-K?
- How did Microsoft's latest 10-Q describe changes in operating expenses?
- Compare the risk disclosures in the latest 10-K filings for two selected companies.
- What does a company's filing say about its exposure to a particular business risk?

Answers must be supported by retrieved filing passages and clearly identify their sources.

## 13. Deferred scope

The following capabilities are intentionally excluded from the initial implementation:

- Broad historical filing ingestion.
- 8-K filings.
- Filing exhibits and supplementary documents.
- XBRL financial fact extraction.
- Structured financial statement modeling.
- Additional document providers.
- Advanced reranking.
- Autonomous agents and agentic workflows.
- Scheduled SEC ingestion and automated orchestration.
- Production deployment.

These can be evaluated after the initial RAG workflow is operational.

## 14. Key design decisions

| Decision | Initial choice | Rationale |
|---|---|---|
| Repository | Existing MDC project | One platform, independent analytical domains |
| SEC integration | Adapt original MDP implementation | Preserve existing engineering work |
| SEC API client | `connectors/sec.py` | Consistent with existing connector conventions |
| Original document storage | Unity Catalog Volume | Appropriate for original unstructured files |
| Filing inventory | `bronze.sec_filings` | One row per filing |
| Extracted document corpus | `bronze.sec_filing_chunks` | One row per chunk |
| Document extraction | Docling | Structured document extraction |
| Chunking | Section-aware, initially 600 tokens / 80 overlap | Preserve context for retrieval |
| Search | Databricks AI Search | Databricks-native retrieval |
| Search source | Bronze chunk table | Delta remains authoritative |
| RAG execution | Databricks Model Serving | Expose the complete RAG application |
| User interface | Existing Streamlit application | Integrate with current project |
| Orchestration | Manual initially | Avoid premature operational complexity |

## 15. Completion criteria

The feature is complete when:

1. The latest 10-K and 10-Q filings for the eight default symbols have been discovered and ingested.
2. Original filing documents are preserved in Unity Catalog Volumes.
3. Filing metadata and processing status are available in Bronze.
4. Docling has extracted and chunked filing content into Bronze.
5. Databricks AI Search retrieves relevant chunks.
6. The RAG application returns grounded answers with source citations.
7. The RAG endpoint is deployed and accessible.
8. The existing Streamlit application exposes the SEC Filing Research experience.
9. The feature works in both development and QA environments.
10. Existing market-data functionality remains operational.

---

**Architectural outcome:** The existing Market Data Comparison platform will support two independent analytical domains: structured market-data analytics and unstructured SEC filing research. Both share the Databricks platform, governance, deployment conventions, and Streamlit application while maintaining separate ingestion and data-product boundaries.
