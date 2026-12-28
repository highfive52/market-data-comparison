# SEC EDGAR Filing Research — Design & Implementation Plan

**Project:** `market-data-comparison`
**Feature branch:** `feature/sec-edgar-rag`
**Platform:** Databricks Lakehouse
**Primary Technologies:** Python, SEC EDGAR APIs, Unity Catalog Volumes, Delta Lake, Docling, Databricks AI Search, Model Serving, Streamlit
**Status:** In progress
**Target environments:** `mdc_dev`, `mdc_qa` (production reserved)

---

## 1. Objective

Extend the existing Market Data Comparison project with a retrieval-augmented generation (RAG) capability for researching SEC company filings.

The feature will ingest SEC filings for the project's eight default stock symbols, preserve original filing documents, extract and process document content, prepare a unified retrieval corpus, index the content for semantic retrieval, and expose a conversational research interface through the existing Streamlit application.

The initial implementation will focus on the latest available annual and quarterly filings:

- Latest 10-K for each company.
- Latest 10-Q for each company.
- Primary filing document only; exhibits are deferred.

The initial target is approximately 16 filings, subject to filing availability.

The goal is to demonstrate an end-to-end document ingestion and retrieval architecture using Databricks-native capabilities wherever practical.

## 2. Architectural principles

The feature follows these principles:

1. **Reuse existing SEC integration work.** Adapt the SEC client, filing discovery service, and filing models from the original `market-data-platform` project rather than rebuilding the connector.
2. **Databricks-native storage and persistence.** Use Unity Catalog Volumes for original documents and Delta tables for filing metadata and extracted content.
3. **Preserve source documents.** Original SEC filings are immutable source artifacts. Processing changes should not require downloading the original documents again.
4. **Separate ingestion from document processing.** SEC discovery and downloading should be independent of Docling extraction and content preparation.
5. **Preserve source-specific processing structures.** Narrative chunks and structured table records follow separate Bronze processing paths.
6. **Build a unified retrieval corpus in Silver.** Standardize narrative and table content into one queryable retrieval dataset without discarding their source-specific metadata.
7. **Keep AI Search as a serving asset.** The search index is derived from the Silver retrieval corpus and can be rebuilt independently.
8. **Keep the RAG application separate from the Streamlit UI.** Retrieval, prompt construction, and LLM inference belong in the RAG application; Streamlit provides the user interface.
9. **Keep market data and SEC research as independent analytical domains.** The new feature should not alter existing market-data ingestion or Gold contracts.
10. **Start with manual execution.** Automated orchestration is deferred until the feature is working and its operational requirements are understood.
11. **Validate platform capabilities before committing to dependencies.** Docling serverless compatibility, AI Search availability, and Model Serving capabilities must be tested in the target workspace.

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
Structured Docling Document
      |
      +--------------------------+
      |                          |
      v                          v
Narrative Processing       Table Processing
HybridChunker              Structured table extraction
      |                          |
      v                          v
Bronze: narrative          Bronze: table
chunks                     records
      |                          |
      +------------+-------------+
                   |
                   v
        Silver: unified retrieval
                corpus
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

### Data ownership boundaries

| Component | Responsibility |
|---|---|
| SEC ingestion | Discover filings and preserve original documents |
| Docling processing | Extract document structure and generate source-derived content |
| Bronze | Preserve traceable narrative chunks and structured table records |
| Silver | Standardize and validate the unified retrieval corpus |
| AI Search | Provide semantic retrieval over Silver content |
| RAG application | Retrieve evidence, construct prompts, invoke the LLM, and produce citations |
| Streamlit | Provide the user-facing research experience |

Original SEC HTML remains the source of truth. Bronze preserves processing outputs and their lineage. Silver is the authoritative retrieval dataset submitted for indexing. AI Search is a derived serving asset.

## 4. Source code organization

The existing project package is `market_data_comparison`. The SEC implementation will follow its existing conventions.

Proposed structure:

```text
src/market_data_comparison/
├── connectors/
│   └── sec.py
├── ingestion/
│   └── sec/
│       ├── models.py
│       ├── filing_service.py
│       └── document_service.py
├── processing/
│   └── sec/
│       ├── docling_service.py
│       ├── elements.py
│       ├── chunking.py
│       ├── table_extraction.py
│       └── chunk_service.py
└── jobs/
    ├── sec_filings.py
    └── sec_document_processing.py
```

### Module responsibilities

| Module | Responsibility |
|---|---|
| `connectors/sec.py` | SEC HTTP communication, ticker/CIK resolution, submissions retrieval, document downloads |
| `ingestion/sec/models.py` | Filing metadata contract and related data models |
| `ingestion/sec/filing_service.py` | Filing discovery, selection, and metadata normalization |
| `ingestion/sec/document_service.py` | Download, checksum, and original document persistence |
| `processing/sec/docling_service.py` | Docling document conversion |
| `processing/sec/elements.py` | Access and normalize relevant document elements and metadata |
| `processing/sec/chunking.py` | Narrative chunk generation using HybridChunker |
| `processing/sec/table_extraction.py` | Structured table extraction and retrieval-record preparation |
| `processing/sec/chunk_service.py` | Coordinate processing paths and prepare persistence-ready records |
| `jobs/sec_filings.py` | Coordinates discovery, downloading, and filing metadata persistence |
| `jobs/sec_document_processing.py` | Coordinates document extraction, chunking, table processing, and Delta persistence |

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
/Volumes/mdc_dev/bronze/raw_market_data/
  provider=sec/
    cik=0000320193/
      form=10-K/
        accession=000032019326000026/
          filing.html
```

The original SEC document is preserved without replacing it with extracted or chunked content.

Docling intermediate artifacts may be retained separately if they prove useful for reproducibility, debugging, or reprocessing. They are not required as a production serving layer.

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

### 5.3 Bronze table: `mdc_dev.bronze_sec_narrative_chunks`

**Grain:** One record per narrative chunk.

This table contains narrative content generated by Docling HybridChunker. It preserves the document and filing metadata necessary to trace each chunk to its original source.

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
| `section_title` | Section heading, when available |
| `section_path` | Document section hierarchy, when available |
| `chunk_index` | Chunk position within the document or section |
| `chunk_text` | Narrative text |
| `source_element_refs` | References to originating Docling elements |
| `source_file_path` | Original document path |
| `source_checksum` | Original document checksum |
| `processing_version` | Extraction and chunking configuration identity |
| `docling_version` | Docling version |
| `processing_run_id` | Processing run identifier |
| `processed_at_utc` | Processing timestamp |

Narrative content should be independently retrievable and should retain relevant section context.

The processing path should filter obvious administrative content that does not contribute to filing research, such as table-of-contents material and exhibit indexes, where it can be identified reliably.

### 5.4 Bronze table: `mdc_dev.bronze_sec_table_records`

**Grain:** One record per retrieval-oriented table record.

This table contains structured table-derived content prepared from Docling's document model.

The table extraction path is separate from narrative chunking because HybridChunker's flattened table serialization can produce repetitive or ambiguous content that is not suitable for semantic retrieval.

The processing path should preserve:

- Original Docling table reference.
- Table dimensions.
- Cell text.
- Row and column positions.
- Cell spans.
- Relevant column and row context.
- Original filing identity and source lineage.

Proposed columns:

| Column | Description |
|---|---|
| `table_record_id` | Deterministic table-record identifier |
| `cik` | SEC company identifier |
| `ticker` | Stock symbol |
| `company_name` | Company name |
| `accession_number` | Filing identifier |
| `filing_type` | 10-K or 10-Q |
| `filing_date` | Filing date |
| `period_of_report` | Reporting period |
| `table_ref` | Docling table reference |
| `table_title` | Table title or contextual description, when available |
| `row_reference` | Source row reference or position |
| `record_type` | Table record classification |
| `content` | Retrieval-oriented text representation |
| `structured_cells` | Original cell text and positional metadata |
| `source_file_path` | Original document path |
| `source_checksum` | Original document checksum |
| `processing_version` | Extraction and table-processing configuration identity |
| `docling_version` | Docling version |
| `processing_run_id` | Processing run identifier |
| `processed_at_utc` | Processing timestamp |

The exact table-record grain and serialization will be validated through representative filings before the schema is finalized.

Table records should preserve enough context to make values interpretable. For example, a revenue value should retain the associated metric, reporting period, and units where those are available from the source table.

Do not assume that every table is useful for retrieval. Administrative tables, duplicate indexes, and exhibit lists should not automatically become retrieval records.

Table selection must not depend on hardcoded Docling table IDs. IDs observed in one filing are not reliable identifiers across companies or filings.

The original structured cell information should remain available even when a more compact retrieval-oriented representation is generated.

### 5.5 Silver table: `mdc_dev.silver_sec_retrieval_corpus`

**Grain:** One record per approved retrieval item.

This table unifies narrative chunks and table-derived records into a standardized retrieval corpus.

It is the authoritative queryable dataset used as the source for Databricks AI Search.

Proposed common columns:

| Column | Description |
|---|---|
| `record_id` | Deterministic retrieval-record identifier |
| `cik` | SEC company identifier |
| `ticker` | Stock symbol |
| `company_name` | Company name |
| `accession_number` | Filing identifier |
| `form` | 10-K or 10-Q |
| `filing_date` | Filing date |
| `period_of_report` | Reporting period |
| `source_checksum` | Original document checksum |
| `content_type` | `narrative` or `table` |
| `content` | Retrieval text submitted for embedding |
| `processing_version` | Processing configuration identity |

Source-specific metadata should remain available rather than being forced into semantically identical fields.

Examples:

**Narrative metadata**
- `section_title`
- `section_path`
- `chunk_index`
- `source_element_refs`

**Table metadata**
- `table_ref`
- `table_title`
- `row_reference`
- `record_type`
- `structured_cells`

The unified corpus should standardize the fields needed for retrieval, filtering, auditing, and citation while preserving meaningful differences between narrative and table content.

Silver processing should validate:

- Required filing identity.
- Nonempty retrieval content.
- Unique record identifiers.
- Supported content types.
- Processing-version consistency.
- Source lineage.
- Duplicate and malformed records.

Only approved current processing versions should be included in the initial retrieval corpus. Historical processing versions may remain in Bronze for traceability and comparison.

### 5.6 Processing identity and idempotency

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
+ narrative chunking configuration
+ table extraction configuration
```

Record identity should be deterministic for a given processing version and source document.

Narrative and table records should have distinct, deterministic identifiers. Silver `record_id` values should remain stable for the same source record and processing version.

This allows the original document to remain unchanged while supporting new extraction or processing versions.

## 6. Document processing

Docling will be used to extract structured content from the original SEC filing documents.

The processing service will consume the original HTML from the Unity Catalog Volume. It will not repeat SEC discovery or downloading.

### 6.1 Common extraction stage

1. Read the original filing from the Unity Catalog Volume.
2. Convert the HTML document using Docling.
3. Preserve the structured Docling document model.
4. Capture filing identity, source checksum, and processing configuration.
5. Route the structured content into the narrative and table processing paths.

The structured Docling document is the common source for both paths.

### 6.2 Narrative processing

1. Identify narrative content and relevant document structure.
2. Generate narrative chunks using Docling HybridChunker.
3. Preserve section headings and hierarchy where available.
4. Retain source element references and filing lineage.
5. Filter obvious administrative material where it can be identified reliably.
6. Write persistence-ready records to `bronze_sec_narrative_chunks`.

Initial chunking configuration:

- Provisional maximum chunk size: approximately 400 tokens.
- HybridChunker is responsible for narrative chunk generation.
- Preserve contextual headings and document hierarchy where available.
- Do not impose a fixed overlap without evidence that it improves retrieval.
- Validate chunk quality and retrieval relevance before finalizing configuration.

The 400-token setting is a starting point based on local experiments, not a permanent design constraint.

### 6.3 Table processing

1. Identify tables from the structured Docling document.
2. Extract populated cells and their row/column positions.
3. Preserve cell spans and available table metadata.
4. Identify relevant table context from surrounding document structure and table content.
5. Generate retrieval-oriented records that preserve row and column meaning.
6. Retain structured cell information for auditing and future processing.
7. Write persistence-ready records to `bronze_sec_table_records`.

Table records will follow a separate processing strategy from narrative chunks. They should not be forced into the same token-size rules.

Table extraction should not assume that Docling supplies semantic row-header or column-header flags. The initial Apple 10-K experiment did not provide useful header classifications for the extracted HTML tables.

Likewise, page-level provenance was not available in that experiment. Page-level citations must not be assumed until validated on representative filings.

The processing implementation should avoid financial-statement-specific hardcoding. It should preserve source structure and context rather than attempt to interpret every financial value into a custom financial data model.

### 6.4 Silver corpus construction

After both Bronze processing paths complete:

1. Select approved current processing versions.
2. Standardize filing metadata and record identity.
3. Map narrative and table text into the common `content` field.
4. Preserve source-specific metadata.
5. Validate required fields, content, and identifiers.
6. Materialize `silver_sec_retrieval_corpus`.

The Silver table should be the single source table for AI Search.

### 6.5 Processing flow

```text
Original SEC HTML
       |
       v
Docling conversion
       |
       v
Structured Docling document
       |
       +-------------------------+
       |                         |
       v                         v
Narrative extraction       Structured table extraction
       |                         |
       v                         v
HybridChunker              Table record preparation
       |                         |
       v                         v
Bronze narrative           Bronze table records
chunks
       |                         |
       +------------+------------+
                    |
                    v
          Silver retrieval corpus
                    |
                    v
              AI Search
```

### 6.6 Runtime compatibility

Docling execution environment and dependency compatibility with Databricks serverless resources must be validated before processing all filings.

Validation must cover:

- Dependency installation and imports.
- Actual SEC HTML conversion.
- Tokenizer availability and caching.
- Runtime memory consumption.
- Conversion and processing duration.
- Successful persistence to Delta.
- Repeat execution and idempotency.
- Representative narrative and table extraction quality.

Local conversion success is not sufficient evidence of serverless compatibility.

## 7. Databricks AI Search

Create an AI Search index over:

```text
mdc_dev.silver_sec_retrieval_corpus
```

The Silver retrieval corpus is the authoritative source for indexing.

The index should support semantic retrieval using the `content` field and useful filing metadata.

Metadata should allow retrieval to be filtered by:

- Ticker.
- Filing type.
- Filing date.
- Reporting period.
- Accession number.
- Content type.

The initial implementation will use a Delta Sync index, subject to workspace feature availability and compatibility.

Embedding generation will be handled by the selected Databricks AI Search configuration. Docling and local processing code will not generate embedding vectors.

### 7.1 Index ownership and auditing

The AI Search index is a derived serving asset, not an authoritative storage layer.

The design does not require a separate AI Search writeback table initially.

Responsibilities are separated as follows:

| Requirement | Source |
|---|---|
| Inspect retrieval content | Silver retrieval corpus |
| Audit narrative and table records | Silver retrieval corpus |
| Research filing content with SQL | Silver retrieval corpus |
| Rebuild the search index | Silver retrieval corpus |
| Monitor index synchronization and health | AI Search operational/index monitoring |

Silver identifies what should be indexed. It does not, by itself, prove that every record has successfully synchronized to the index.

Index synchronization status and operational health must therefore be monitored separately using the available AI Search capabilities.

A separate writeback or reconciliation table can be considered later if operational requirements justify maintaining per-record indexing state.

### 7.2 Index prerequisites

Before implementation, validate:

- AI Search availability and permissions in the workspace.
- Delta Sync support for the selected source table.
- Required Delta change-tracking capabilities.
- Supported embedding model and endpoint availability.
- Metadata filtering behavior.
- Index synchronization behavior and monitoring.
- Free Edition restrictions and potential usage costs.

The index should be rebuildable from the approved Silver records.

## 8. RAG application

The RAG application will coordinate the question-answering process.

Expected request flow:

1. Receive a user question and optional ticker, filing, or content-type filters.
2. Retrieve relevant narrative and table records from Databricks AI Search.
3. Assemble a grounded prompt containing the retrieved content.
4. Invoke the selected LLM.
5. Return the answer with source citations.

The selected embedding configuration will be managed through AI Search. The RAG application should use the configured retrieval service rather than independently generating vectors unless a later design decision requires it.

The application should not answer filing-specific questions using unsupported assumptions or uncited general knowledge.

### Citation requirements

Answers should include enough information to identify the source:

- Ticker.
- Company name.
- Filing type.
- Filing date.
- Reporting period.
- Section title or table context.
- SEC filing URL.
- Accession number.

Where practical, include the relevant chunk or table-record reference.

Page numbers should only be included when reliable source page provenance is available. If the source does not provide reliable page-level references, citations should identify the filing and section or table context instead.

Table-derived answers should retain the relevant metric, reporting period, units, and row/column context where available.

The RAG application should be exposed through a Databricks Model Serving endpoint, subject to workspace capability validation. The endpoint represents the RAG application, not merely a standalone LLM.

Model, embedding, and serving implementation choices will be validated against available Databricks workspace capabilities before being committed.

## 9. Streamlit integration

Add a new page to the existing Streamlit application:

**SEC Filing Research**

Expected capabilities:

- Ask natural-language questions about company filings.
- Select or filter by ticker.
- Filter by filing type.
- Optionally distinguish narrative and table retrieval.
- Display grounded answers.
- Show supporting filing citations.
- Provide links to the original SEC filings.
- Identify the filing and section or table supporting each retrieved passage.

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

Do not assume that every AI Search, model-serving, or foundation-model capability is available in the current Databricks Free Edition workspace.

Validate entitlements, model availability, Delta Sync prerequisites, and potential usage costs before building those dependencies into the deployment workflow.

## 11. Implementation milestones

### M0 — Design and architecture

**Status:** In progress

- [x] Create feature branch `feature/sec-edgar-rag`.
- [x] Establish SEC RAG as a separate feature within the existing MDC project.
- [x] Agree on original filing storage in Unity Catalog Volumes.
- [x] Establish filing-level metadata inventory.
- [x] Identify reusable SEC implementation in the original project.
- [x] Establish proposed package structure.
- [x] Validate initial SEC ingestion and Volume landing.
- [x] Validate local Docling conversion and HybridChunker output.
- [x] Inspect structured Docling table extraction.
- [x] Agree on separate narrative and table Bronze processing paths.
- [x] Agree on unified Silver retrieval corpus.
- [x] Agree on AI Search indexing of Silver.
- [x] Establish that no AI Search writeback table is required initially.
- [ ] Commit this implementation document.
- [ ] Validate Databricks AI Search and Model Serving availability.

**Exit criteria:** Design decisions and implementation boundaries documented.

### M1 — SEC connector and filing discovery

**Status:** Implemented; confirm remaining validation coverage.

- [x] Adapt the original SEC client.
- [x] Implement SEC User-Agent configuration.
- [x] Implement appropriate rate limiting and retry behavior.
- [x] Adapt SEC ticker-to-CIK resolution.
- [x] Adapt filing metadata models.
- [x] Implement latest 10-K and 10-Q discovery.
- [x] Validate filing discovery for the eight default symbols.
- [ ] Confirm unit-test coverage using representative SEC API responses.

**Exit criteria:** Execution can discover the expected filings and return normalized metadata without requiring Databricks storage.

### M2 — Original filing downloads and Volume landing

**Status:** Implemented; validate remaining operational cases.

- [x] Adapt the original document download service.
- [x] Implement deterministic Volume paths.
- [x] Implement document checksums.
- [x] Implement download idempotency.
- [x] Validate downloaded HTML documents.
- [x] Implement environment-aware Volume configuration.
- [x] Validate successful downloads for the initial filing set.
- [x] Validate repeat execution does not download existing files again.
- [ ] Confirm failure-handling test coverage.

**Exit criteria:** Original filing documents are stored in the development Volume and can be identified by accession number and checksum.

### M3 — Filing inventory and Bronze metadata

**Status:** Implemented; confirm final schema and validation.

- [x] Create the filing inventory in the development environment.
- [x] Implement filing metadata persistence.
- [x] Implement filing-level idempotency.
- [x] Track download and processing status.
- [x] Preserve ingestion run lineage.
- [ ] Validate the complete initial filing inventory.
- [ ] Confirm failure and repeat-ingestion behavior.

**Exit criteria:** One authoritative inventory record exists per discovered filing, with source path, checksum, and processing status.

### M4 — Docling extraction and Bronze/Silver retrieval corpus

**Status:** In progress

- [x] Validate local Docling HTML conversion.
- [x] Validate initial HybridChunker narrative output.
- [x] Compare provisional narrative chunk sizes.
- [x] Inspect Docling structured table representation.
- [x] Validate extraction of representative financial tables.
- [ ] Validate Docling compatibility on Databricks serverless resources.
- [ ] Implement reusable Docling conversion service.
- [ ] Implement narrative content selection and normalization.
- [ ] Implement narrative chunk generation using HybridChunker.
- [ ] Implement structured table extraction.
- [ ] Implement retrieval-oriented table record preparation.
- [ ] Define deterministic narrative and table record identifiers.
- [ ] Implement processing-version metadata.
- [ ] Create `mdc_dev.bronze_sec_narrative_chunks`.
- [ ] Create `mdc_dev.bronze_sec_table_records`.
- [ ] Persist narrative and table processing outputs.
- [ ] Create `mdc_dev.silver_sec_retrieval_corpus`.
- [ ] Validate Silver record identity, content, and lineage.
- [ ] Update filing processing status.
- [ ] Validate extracted content against original documents.
- [ ] Validate repeat processing and idempotency.

**Exit criteria:** Filing documents produce traceable narrative chunks and structured table records in Bronze, which are standardized into a validated Silver retrieval corpus.

### M5 — Databricks AI Search

- [ ] Validate AI Search availability and permissions.
- [ ] Validate Delta Sync prerequisites for the Silver source.
- [ ] Select embedding model.
- [ ] Create Delta Sync index over `silver_sec_retrieval_corpus`.
- [ ] Configure indexed text and metadata fields.
- [ ] Implement retrieval filters.
- [ ] Test narrative retrieval using representative filing questions.
- [ ] Test table retrieval using representative financial questions.
- [ ] Evaluate retrieval relevance and citation metadata.
- [ ] Validate synchronization monitoring and index rebuild behavior.

**Exit criteria:** Relevant narrative and table records can be retrieved from the index with sufficient metadata to identify their sources.

### M6 — RAG application and Model Serving

- [ ] Select LLM and serving configuration.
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

### Unit testing

- SEC API response parsing.
- CIK resolution.
- Filing selection.
- Metadata normalization.
- Checksum calculation.
- Narrative chunk identity generation.
- Table record identity generation.
- Table cell extraction and positional preservation.
- Silver record standardization.
- Error handling and retry behavior.

### Processing testing

- Docling conversion of representative SEC HTML filings.
- Narrative chunk coherence and section context.
- Table extraction and cell-position preservation.
- Identification and exclusion of administrative tables.
- Retrieval-content completeness and readability.
- Processing-version reproducibility.
- Repeat execution and idempotency.
- Runtime memory consumption and execution duration.

### Integration testing

- SEC API access.
- Original document downloads.
- Unity Catalog Volume writes.
- Bronze filing metadata persistence.
- Docling extraction in Databricks serverless resources.
- Bronze narrative and table persistence.
- Silver retrieval corpus construction.
- AI Search indexing and synchronization.
- Semantic retrieval.
- RAG endpoint inference.

### Retrieval validation

Representative questions should test both narrative and table retrieval.

**Narrative questions:**

- What were Apple's primary risk factors in its latest 10-K?
- How did Microsoft's latest 10-Q describe changes in operating expenses?
- Compare the risk disclosures in the latest 10-K filings for two selected companies.
- What does a company's filing say about its exposure to a particular business risk?

**Table questions:**

- What was Apple's total net sales for the latest reported fiscal year?
- How did Apple's product and services revenue change across the reported years?
- What were Microsoft's reported total assets and total liabilities?
- What financial values were reported for a selected metric in the latest filing?

Answers must be supported by retrieved filing passages or table records and clearly identify their sources.

Retrieval testing should assess:

- Whether relevant records are returned.
- Whether table values retain the correct metric and reporting-period context.
- Whether narrative passages preserve sufficient surrounding context.
- Whether metadata filters work as expected.
- Whether citations identify the correct filing and source context.
- Whether the RAG application acknowledges insufficient evidence rather than inventing an answer.

### End-to-end validation

Validate the complete flow:

```text
SEC discovery
     |
     v
Original filing download
     |
     v
Unity Catalog Volume
     |
     v
Docling processing
     |
     +----------------------+
     |                      |
     v                      v
Narrative Bronze       Table Bronze
     |                      |
     +----------+-----------+
                |
                v
          Silver corpus
                |
                v
           AI Search
                |
                v
          RAG application
                |
                v
          Model Serving
                |
                v
            Streamlit
```

## 13. Deferred scope

The following capabilities are intentionally excluded from the initial implementation:

- Broad historical filing ingestion.
- 8-K filings.
- Filing exhibits and supplementary documents.
- XBRL financial fact extraction.
- Structured financial statement modeling.
- Advanced financial table interpretation.
- Additional document providers.
- Advanced reranking.
- Autonomous agents and agentic workflows.
- Scheduled SEC ingestion and automated orchestration.
- Per-record AI Search writeback or reconciliation tables.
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
| Narrative Bronze | `bronze_sec_narrative_chunks` | Preserve narrative processing output |
| Table Bronze | `bronze_sec_table_records` | Preserve structured table-derived records |
| Document extraction | Docling | Structured document extraction |
| Narrative chunking | Docling HybridChunker | Token-aware narrative chunking |
| Narrative chunk size | Approximately 400 tokens, provisional | Based on initial local experiments; validate retrieval quality |
| Table processing | Structured Docling table extraction | Preserve row and column context instead of flattened chunk serialization |
| Unified retrieval corpus | `silver_sec_retrieval_corpus` | One standardized source for semantic retrieval |
| Search | Databricks AI Search | Databricks-native retrieval |
| Search source | Silver retrieval corpus | Separate processing outputs from serving requirements |
| Embedding generation | Databricks AI Search | Avoid generating vectors in local processing code |
| AI Search writeback table | Not required initially | Silver is authoritative for content auditing; index health is monitored separately |
| RAG execution | Databricks Model Serving | Expose the complete RAG application |
| User interface | Existing Streamlit application | Integrate with current project |
| Orchestration | Manual initially | Avoid premature operational complexity |

## 15. Completion criteria

The feature is complete when:

1. The latest 10-K and 10-Q filings for the eight default symbols have been discovered and ingested.
2. Original filing documents are preserved in Unity Catalog Volumes.
3. Filing metadata and processing status are available in Bronze.
4. Docling has extracted narrative content and structured tables from filing documents.
5. Narrative chunks and table records are persisted in their respective Bronze tables.
6. A validated Silver retrieval corpus contains approved narrative and table records.
7. Databricks AI Search retrieves relevant content from Silver.
8. The RAG application returns grounded answers with source citations.
9. The RAG endpoint is deployed and accessible.
10. The existing Streamlit application exposes the SEC Filing Research experience.
11. The feature works in both development and QA environments.
12. Existing market-data functionality remains operational.

---

**Architectural outcome:** The existing Market Data Comparison platform will support two independent analytical domains: structured market-data analytics and unstructured SEC filing research. Both share the Databricks platform, governance, deployment conventions, and Streamlit application while maintaining separate ingestion and data-product boundaries.

Within SEC research, narrative and table processing remain separate in Bronze, while Silver provides a unified retrieval corpus for Databricks AI Search. This keeps source extraction, retrieval-content preparation, and semantic search independently testable and maintainable.
