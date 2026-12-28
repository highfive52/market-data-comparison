# SEC EDGAR Filing Research — Design & Implementation Plan

**Project:** `market-data-comparison`
**Feature branch:** `feature/sec-edgar-rag`
**Platform:** Databricks Lakehouse
**Primary Technologies:** Python, SEC EDGAR APIs, Unity Catalog Volumes, Delta Lake, Docling, Databricks AI Search, Streamlit
**Status:** Initial implementation complete; further enhancements deferred
**Target environments:** `mdc_dev`, `mdc_qa` (production reserved)

---

## 1. Objective

Extend the existing Market Data Comparison project with a retrieval-augmented generation (RAG) capability for researching SEC company filings.

The initial implementation ingests SEC filings for the project's eight default stock symbols, preserves original filing documents, extracts and processes document content, prepares a unified retrieval corpus, indexes the content for semantic retrieval, and exposes a research interface through the existing Streamlit application.

The initial filing scope focuses on the latest available annual and quarterly filings:

- Latest 10-K for each company.
- Latest 10-Q for each company.
- Primary filing document only; exhibits deferred.

The implementation demonstrates an end-to-end document ingestion, processing, retrieval, and question-answering architecture using Databricks-native capabilities wherever practical.

**Current outcome:** The initial SEC RAG workflow is operational. Filing content is available in a unified Silver retrieval corpus, Databricks AI Search retrieves relevant evidence, and the Streamlit SEC Filing Research page produces answers grounded in retrieved filing records.

## 2. Architectural principles

The feature follows these principles:

1. **Reuse existing SEC integration work.** Adapt the SEC client, filing discovery service, and filing models from the original `market-data-platform` project rather than rebuilding the connector.
2. **Databricks-native storage and persistence.** Use Unity Catalog Volumes for original documents and Delta tables for filing metadata and extracted content.
3. **Preserve source documents.** Original SEC filings are immutable source artifacts. Processing changes should not require downloading the original documents again.
4. **Separate ingestion from document processing.** SEC discovery and downloading are independent of Docling extraction and content preparation.
5. **Preserve source-specific processing structures.** Narrative chunks and structured table records follow separate Bronze processing paths.
6. **Build a unified retrieval corpus in Silver.** Standardize narrative and table content into one queryable retrieval dataset without discarding their source-specific metadata.
7. **Keep AI Search as a serving asset.** The search index is derived from the Silver retrieval corpus and can be rebuilt independently.
8. **Separate retrieval and answer synthesis from the user interface.** The application coordinates retrieval and grounded answer generation; Streamlit provides the user interface.
9. **Keep market data and SEC research as independent analytical domains.** The new feature does not alter existing market-data ingestion or Gold contracts.
10. **Start with manual execution.** Automated orchestration is deferred until operational requirements justify it.
11. **Validate platform capabilities before committing to dependencies.** Docling compatibility, AI Search availability, and Model Serving capabilities are tested in the target workspace.
12. **Separate semantic retrieval from metadata filtering.** AI Search ranks content using semantic and lexical relevance. Structured constraints such as ticker and filing type must be supplied explicitly as metadata filters or otherwise resolved by the application.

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
       Metadata Filters + Retrieval
           + Answer Synthesis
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
| AI Search | Provide semantic and hybrid retrieval over Silver content |
| RAG application | Interpret search constraints, retrieve evidence, construct prompts, invoke the LLM, and produce grounded answers |
| Streamlit | Provide the user-facing research experience |

Original SEC HTML remains the source of truth. Bronze preserves processing outputs and their lineage. Silver is the authoritative retrieval dataset submitted for indexing. AI Search is a derived serving asset.

## 7. Databricks AI Search

An AI Search index has been created over:

```text
mdc_dev.silver.sec_retrieval_index
```

Source table:

```text
mdc_dev.silver.sec_retrieval_corpus
```

The Silver retrieval corpus is the authoritative source for indexing.

The index supports semantic retrieval using the `content` field and returns filing and record metadata alongside retrieved content.

The initial implementation uses hybrid retrieval and Databricks-managed embeddings.

### 7.1 Index ownership and auditing

The AI Search index is a derived serving asset, not an authoritative storage layer.

| Requirement | Source |
|---|---|
| Inspect retrieval content | Silver retrieval corpus |
| Audit narrative and table records | Silver retrieval corpus |
| Research filing content with SQL | Silver retrieval corpus |
| Rebuild the search index | Silver retrieval corpus |
| Monitor index synchronization and health | AI Search operational/index monitoring |

Silver identifies what should be indexed. It does not, by itself, prove that every record has successfully synchronized to the index.

Index synchronization status and operational health must therefore be monitored separately using the available AI Search capabilities.

A separate writeback or reconciliation table is not required for the initial implementation.

### 7.2 Retrieval behavior and metadata filtering

AI Search performs semantic and lexical retrieval over indexed content. It does not automatically interpret identifier columns as structured search constraints.

For example, mentioning Apple in a question does not guarantee that the search will be restricted to Apple's filings. Similarly, mentioning a 10-K does not automatically impose a filing-type constraint.

The application supplies explicit metadata filters when appropriate.

Current application filters include:

- Ticker.
- Filing type.
- Maximum number of retrieved records.

The ticker filter materially improves retrieval precision by excluding records from unrelated companies. Filing-type filtering also constrains the search to the selected filing population.

Metadata filtering and semantic retrieval serve different purposes:

| Capability | Responsibility |
|---|---|
| Natural-language query | Express the research question |
| Semantic/hybrid retrieval | Rank relevant content |
| Metadata filters | Restrict the candidate records |
| Returned metadata | Identify and cite retrieved evidence |

Future enhancements may infer structured filters from natural-language questions. Such interpretation belongs in the application layer; it should not be assumed to happen automatically inside AI Search.

### 7.3 Retrieval validation

Initial retrieval testing demonstrates that the index can retrieve both narrative and table-derived records.

A representative question:

> What were Apple's total net sales, and how did they change year over year?

With the AAPL filter applied, retrieval returned the relevant table-row record:

```text
record_id:
0000320193-000032019326000026-tables-22-row-6

record_type:
table_row

table_ref:
#/tables/22

content:
Total net sales
2026: 478,834
2025: 416,161
2024: 391,035
```

The retrieved evidence supports an answer of $478.834 billion in FY2026, compared with $416.161 billion in FY2025, an increase of approximately 15.1%.

Narrative records also provide supporting context about regional and product-category performance.

Testing without a company filter demonstrated that unrelated company records could enter the retrieved evidence. Applying the AAPL filter substantially improved relevance.

A separate test with AAPL and a 10-Q filter did not retrieve the annual figures because the relevant source was the 10-K. The application correctly reported insufficient evidence rather than inventing the requested figures.

These tests establish a functional retrieval baseline. Further retrieval tuning is deferred until additional failures or use cases justify it.

## 8. RAG application

The RAG application coordinates the question-answering process.

Current request flow:

1. Receive a natural-language research question.
2. Receive optional ticker and filing-type filters.
3. Submit the question and explicit metadata constraints to Databricks AI Search.
4. Retrieve ranked narrative and table records.
5. Construct a grounded prompt using the retrieved evidence.
6. Invoke the configured LLM inference capability.
7. Return an answer based on the retrieved evidence.
8. Retain the retrieval result set for evidence inspection and citation.

The application should not answer filing-specific questions using unsupported assumptions or uncited general knowledge.

### Citation and evidence requirements

Answers should identify the supporting retrieval records.

The retrieval records currently expose:

- `record_id`
- `record_type`
- `table_ref`
- `content`
- `score`

The record identifier provides a traceable reference to the underlying filing and source record.

The application should preserve enough filing metadata to identify the company, filing type, filing date, reporting period, and accession number.

Table-derived answers should retain the relevant metric, reporting period, units, and row/column context where available.

Page numbers should only be included when reliable source page provenance is available.

### Answer grounding and insufficient evidence

The application should distinguish between:

- Evidence that directly supports the requested answer.
- Evidence that provides relevant background but does not establish the requested value.
- Evidence that is missing or insufficient.

For example, a filing may discuss regional revenue growth without providing consolidated net sales figures. The application should not infer the consolidated figure from regional commentary.

When the retrieved evidence does not support an answer, the application should explicitly state that the requested information cannot be verified from the available evidence.

## 9. Streamlit integration

The existing Streamlit application now includes:

**SEC Filing Research**

The page provides:

- Natural-language research questions.
- Optional ticker filtering.
- Optional filing-type filtering.
- A configurable maximum retrieval count.
- An Answer tab.
- A Retrieved Evidence tab.

The application uses the shared Databricks service-principal credentials while maintaining a separate AI Search client from the existing Databricks SQL connection.

The answer and evidence views use the same retrieval result set. This makes the answer auditable and avoids discrepancies caused by executing a separate search for the evidence display.

Existing market-data pages and functionality remain separate and unchanged.

## 11. Implementation milestones

### M0 — Design and architecture

**Status:** Complete

- [x] Create feature branch `feature/sec-edgar-rag`.
- [x] Establish SEC RAG as a separate feature within the existing MDC project.
- [x] Agree on original filing storage in Unity Catalog Volumes.
- [x] Establish filing-level metadata inventory.
- [x] Identify reusable SEC implementation in the original project.
- [x] Establish package structure.
- [x] Validate initial SEC ingestion and Volume landing.
- [x] Validate local Docling conversion and HybridChunker output.
- [x] Inspect structured Docling table extraction.
- [x] Agree on separate narrative and table Bronze processing paths.
- [x] Agree on unified Silver retrieval corpus.
- [x] Agree on AI Search indexing of Silver.
- [x] Establish that no AI Search writeback table is required initially.
- [x] Document implementation boundaries and design decisions.

### M1 — SEC connector and filing discovery

**Status:** Implemented

- [x] Adapt the original SEC client.
- [x] Implement SEC User-Agent configuration.
- [x] Implement appropriate rate limiting and retry behavior.
- [x] Adapt SEC ticker-to-CIK resolution.
- [x] Adapt filing metadata models.
- [x] Implement latest 10-K and 10-Q discovery.
- [x] Validate filing discovery for the eight default symbols.

### M2 — Original filing downloads and Volume landing

**Status:** Implemented

- [x] Adapt the original document download service.
- [x] Implement deterministic Volume paths.
- [x] Implement document checksums.
- [x] Implement download idempotency.
- [x] Validate downloaded HTML documents.
- [x] Implement environment-aware Volume configuration.
- [x] Validate successful downloads for the initial filing set.
- [x] Validate repeat execution does not download existing files again.

### M3 — Filing inventory and Bronze metadata

**Status:** Implemented

- [x] Create the filing inventory in the development environment.
- [x] Implement filing metadata persistence.
- [x] Implement filing-level idempotency.
- [x] Track download and processing status.
- [x] Preserve ingestion run lineage.
- [x] Validate the initial filing inventory and repeat-ingestion behavior.

### M4 — Docling extraction and Bronze/Silver retrieval corpus

**Status:** Implemented

- [x] Validate local Docling HTML conversion.
- [x] Validate initial HybridChunker narrative output.
- [x] Compare provisional narrative chunk sizes.
- [x] Inspect Docling structured table representation.
- [x] Validate extraction of representative financial tables.
- [x] Implement reusable document processing.
- [x] Implement narrative content selection and normalization.
- [x] Implement narrative chunk generation using HybridChunker.
- [x] Implement structured table extraction.
- [x] Implement retrieval-oriented table record preparation.
- [x] Define deterministic narrative and table record identifiers.
- [x] Implement processing-version metadata.
- [x] Persist narrative and table processing outputs.
- [x] Create the Silver retrieval corpus.
- [x] Validate Silver record identity, content, and lineage.
- [x] Validate extracted content against original documents.

The resulting corpus contains:

| Content type | Records |
|---|---:|
| Narrative | 1,780 |
| Complete tables | 875 |
| Table rows | 9,820 |
| **Total** | **12,475** |

### M5 — Databricks AI Search

**Status:** Implemented and validated

- [x] Validate AI Search availability and permissions.
- [x] Validate Delta Sync prerequisites for the Silver source.
- [x] Select Databricks-managed embedding configuration.
- [x] Create the AI Search index over the Silver retrieval corpus.
- [x] Configure indexed text and metadata fields.
- [x] Validate index synchronization.
- [x] Implement application-level retrieval filters.
- [x] Test narrative retrieval using representative filing questions.
- [x] Test table retrieval using representative financial questions.
- [x] Evaluate retrieval relevance and citation metadata.
- [x] Validate that the index can be queried from the Streamlit application.

### M6 — RAG application and answer synthesis

**Status:** Initial implementation working

- [x] Implement retrieval orchestration.
- [x] Implement grounded prompt construction.
- [x] Implement LLM inference.
- [x] Implement answer generation using retrieved evidence.
- [x] Validate source-record references.
- [x] Validate insufficient-evidence behavior.
- [x] Test financial question answering using table-derived evidence.
- [x] Validate that company filtering improves retrieval relevance.

Further enhancements to query interpretation, iterative retrieval, and reranking are deferred.

### M7 — Streamlit integration

**Status:** Initial implementation working

- [x] Add SEC Filing Research page.
- [x] Implement question input.
- [x] Implement ticker and filing filters.
- [x] Implement configurable retrieval result limit.
- [x] Connect to Databricks AI Search.
- [x] Display synthesized answers.
- [x] Display retrieved evidence.
- [x] Preserve the same retrieval result set for answer and evidence views.
- [x] Validate existing market-data functionality remains operational.

### M8 — QA integration and deployment

**Status:** Deferred

- [ ] Deploy SEC feature resources to QA.
- [ ] Validate environment-specific Volume and table paths.
- [ ] Validate AI Search configuration in QA.
- [ ] Validate Streamlit integration against QA.
- [ ] Test failure handling and repeat ingestion.
- [ ] Document deployment and operational procedures.
- [ ] Update the main project plan.

**Exit criteria:** The SEC Filing Research feature works end to end in QA without disrupting existing market-data functionality.

## 12. Testing strategy

Testing is performed at several levels.

### Ingestion and processing

- SEC API response parsing.
- CIK resolution and filing selection.
- Metadata normalization.
- Checksum calculation.
- Original document persistence.
- Narrative chunk generation.
- Table extraction and positional preservation.
- Silver record standardization.
- Repeat execution and idempotency.
- Processing-version reproducibility.

### Retrieval validation

Representative questions test both narrative and table retrieval.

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

Retrieval testing should assess:

- Whether relevant records are returned.
- Whether table values retain the correct metric and reporting-period context.
- Whether narrative passages preserve sufficient surrounding context.
- Whether metadata filters work as expected.
- Whether citations identify the correct filing and source context.
- Whether the RAG application acknowledges insufficient evidence rather than inventing an answer.

Initial testing confirms that:

- Company filtering can materially improve retrieval relevance.
- Table-row records can supply precise financial values.
- Narrative records provide supporting disclosure context.
- Filing-type filters can exclude evidence needed for a question.
- The application can acknowledge insufficient evidence rather than fabricate missing figures.

The current retrieval implementation is considered sufficient for the initial feature. Further optimization should be driven by observed failures or additional use cases.

### End-to-end validation

The initial end-to-end workflow has been exercised:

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
            Streamlit
```

QA deployment and environment validation remain outstanding.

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
- Iterative or multi-query retrieval.
- Automatic extraction of ticker and filing constraints from natural-language questions.
- Autonomous agents and agentic workflows.
- Scheduled SEC ingestion and automated orchestration.
- Per-record AI Search writeback or reconciliation tables.
- QA and production deployment.

These can be evaluated after the initial RAG workflow is operational and actual usage demonstrates a need.

## 14. Key design decisions

| Decision | Initial choice | Rationale |
|---|---|---|
| Repository | Existing MDC project | One platform, independent analytical domains |
| SEC integration | Adapt original MDP implementation | Preserve existing engineering work |
| Original document storage | Unity Catalog Volume | Appropriate for original unstructured files |
| Filing inventory | `bronze.sec_filings` | One row per filing |
| Narrative Bronze | Narrative chunk records | Preserve narrative processing output |
| Table Bronze | Structured table records | Preserve table-derived records |
| Document extraction | Docling | Structured document extraction |
| Narrative chunking | Docling HybridChunker | Token-aware narrative chunking |
| Table processing | Structured Docling table extraction | Preserve row and column context |
| Unified retrieval corpus | `silver.sec_retrieval_corpus` | One standardized source for semantic retrieval |
| Search | Databricks AI Search | Databricks-native retrieval |
| Search source | Silver retrieval corpus | Separate processing outputs from serving requirements |
| Embedding generation | Databricks AI Search | Avoid generating vectors in local processing code |
| Retrieval mode | Hybrid | Combine semantic and lexical relevance |
| Metadata filtering | Explicit application-supplied filters | Structured constraints are distinct from semantic relevance |
| AI Search writeback table | Not required initially | Silver remains authoritative for content auditing |
| RAG application | Retrieval and grounded answer synthesis | Separate retrieval and synthesis responsibilities from the UI |
| User interface | Existing Streamlit application | Integrate with current project |
| Orchestration | Manual initially | Avoid premature operational complexity |

## 15. Completion criteria

### Initial implementation

The initial implementation is considered complete when:

1. [x] The initial 10-K and 10-Q filing set has been discovered and ingested.
2. [x] Original filing documents are preserved in Unity Catalog Volumes.
3. [x] Filing metadata and processing status are available in Bronze.
4. [x] Docling extracts narrative content and structured tables.
5. [x] Narrative chunks and table records are persisted.
6. [x] A Silver retrieval corpus contains narrative and table records.
7. [x] Databricks AI Search retrieves relevant content from Silver.
8. [x] The RAG application returns grounded answers using retrieved evidence.
9. [x] The application exposes source-record references and retrieved evidence.
10. [x] The existing Streamlit application exposes the SEC Filing Research experience.
11. [x] Existing market-data functionality remains operational.

### Remaining deployment work

- [ ] Validate the feature in QA.
- [ ] Document environment-specific deployment and operational procedures.
- [ ] Evaluate additional retrieval and synthesis improvements if needed.

---

**Architectural outcome:** The existing Market Data Comparison platform now supports two independent analytical domains: structured market-data analytics and unstructured SEC filing research. Both share the Databricks platform, governance, deployment conventions, and Streamlit application while maintaining separate ingestion and data-product boundaries.

Within SEC research, narrative and table processing remain separate in Bronze, while Silver provides a unified retrieval corpus for Databricks AI Search. The RAG application combines semantic retrieval, explicit metadata filtering, and grounded answer synthesis. This keeps source extraction, retrieval-content preparation, search, and answer generation independently testable and maintainable.
