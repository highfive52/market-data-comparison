# Databricks notebook source
# ruff: noqa: F821
# pyright: reportUndefinedVariable=false

# MAGIC %md
# MAGIC # SEC Document Processing Validation
# MAGIC
# MAGIC **Purpose:** Validate the Docling processing output persisted in the Silver
# MAGIC SEC retrieval corpus.
# MAGIC
# MAGIC **Target:** `mdc_dev.silver.sec_retrieval_corpus`
# MAGIC
# MAGIC The notebook validates the table contract, record integrity, processing
# MAGIC lineage, filing coverage, and the expected baseline record counts from the
# MAGIC initial 16-filing processing run.
# MAGIC
# MAGIC The baseline counts are intentionally explicit. Update them when the input
# MAGIC filing set is intentionally expanded or the processing output is rebuilt.

# COMMAND ----------

from pyspark.sql import functions as F

TARGET_TABLE = "mdc_dev.silver.sec_retrieval_corpus"

EXPECTED_COUNTS = {
    "total": 12_475,
    "narrative": 1_780,
    "table": 10_695,
    "complete_tables": 875,
    "table_rows": 9_820,
}

EXPECTED_TICKERS = [
    "AAPL",
    "MSFT",
    "NVDA",
    "AMD",
    "META",
    "AMZN",
    "GOOGL",
    "TSLA",
]

EXPECTED_FORMS = ["10-K", "10-Q"]

REQUIRED_COLUMNS = [
    "record_id",
    "cik",
    "ticker",
    "company_name",
    "accession_number",
    "form",
    "filing_date",
    "period_of_report",
    "content_type",
    "content",
    "section_title",
    "section_path",
    "chunk_index",
    "table_ref",
    "table_title",
    "record_type",
    "source_checksum",
    "source_element_refs",
    "source_file_path",
    "processing_version",
    "docling_version",
    "processing_run_id",
    "processed_at",
]

REQUIRED_NON_NULL_COLUMNS = [
    "record_id",
    "cik",
    "ticker",
    "company_name",
    "accession_number",
    "form",
    "filing_date",
    "content_type",
    "content",
    "source_checksum",
    "source_file_path",
    "processing_version",
    "docling_version",
    "processing_run_id",
    "processed_at",
]

validation_results = []


def record_check(name: str, passed: bool, details: str) -> None:
    """Record and display one validation result."""
    status = "PASS" if passed else "FAIL"
    validation_results.append(
        {
            "check": name,
            "details": details,
            "status": status,
        }
    )
    print(f"{status}: {name} — {details}")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Verify the Silver target table

# COMMAND ----------

table_exists = spark.catalog.tableExists(TARGET_TABLE)

record_check(
    "SEC retrieval corpus exists",
    table_exists,
    TARGET_TABLE,
)

if not table_exists:
    raise AssertionError(
        f"SEC document processing validation cannot continue: {TARGET_TABLE} does not exist."
    )

corpus_df = spark.table(TARGET_TABLE)
actual_columns = set(corpus_df.columns)

missing_columns = sorted(set(REQUIRED_COLUMNS) - actual_columns)

record_check(
    "Silver corpus contains required columns",
    not missing_columns,
    f"Missing columns: {missing_columns}",
)

if missing_columns:
    raise AssertionError(
        f"SEC retrieval corpus is missing required columns: {missing_columns}"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Validate record-level data integrity
# MAGIC
# MAGIC Every corpus record must have a stable identifier, filing identity, content,
# MAGIC source-file lineage, and processing metadata.

# COMMAND ----------

null_required_conditions = F.lit(False)

for column_name in REQUIRED_NON_NULL_COLUMNS:
    null_required_conditions = null_required_conditions | F.col(column_name).isNull()

rows_with_null_required_values = corpus_df.filter(null_required_conditions).count()

record_check(
    "Required record and lineage fields are populated",
    rows_with_null_required_values == 0,
    f"Rows with one or more null required values: {rows_with_null_required_values:,}",
)

blank_content_rows = corpus_df.filter(
    F.col("content").isNull() | (F.length(F.trim(F.col("content"))) == 0)
).count()

record_check(
    "Content is not null or blank",
    blank_content_rows == 0,
    f"Rows with null or blank content: {blank_content_rows:,}",
)

null_record_ids = corpus_df.filter(F.col("record_id").isNull()).count()

duplicate_record_ids = (
    corpus_df.groupBy("record_id").count().filter(F.col("count") > 1).count()
)

record_check(
    "Record identifiers are populated and unique",
    null_record_ids == 0 and duplicate_record_ids == 0,
    (
        f"Null record IDs: {null_record_ids:,}; "
        f"duplicate record-ID groups: {duplicate_record_ids:,}"
    ),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Validate content-type and record-type classification

# COMMAND ----------

invalid_content_types = corpus_df.filter(
    ~F.col("content_type").isin("narrative", "table")
).count()

record_check(
    "Content types use the expected classifications",
    invalid_content_types == 0,
    f"Rows with unexpected content_type values: {invalid_content_types:,}",
)

invalid_narrative_types = corpus_df.filter(
    (F.col("content_type") == "narrative") & F.col("record_type").isNotNull()
).count()

record_check(
    "Narrative records have no table record type",
    invalid_narrative_types == 0,
    f"Narrative rows with a non-null record_type: {invalid_narrative_types:,}",
)

invalid_table_types = corpus_df.filter(
    (F.col("content_type") == "table")
    & (F.col("record_type").isNull() | ~F.col("record_type").isin("table", "table_row"))
).count()

record_check(
    "Table records are classified as table or table_row",
    invalid_table_types == 0,
    f"Table rows with an invalid record_type: {invalid_table_types:,}",
)

table_records_without_ref = corpus_df.filter(
    (F.col("content_type") == "table") & F.col("table_ref").isNull()
).count()

record_check(
    "Table records retain their Docling table reference",
    table_records_without_ref == 0,
    f"Table rows without table_ref: {table_records_without_ref:,}",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Validate total and categorized record counts
# MAGIC
# MAGIC These checks use the initial processing-run baseline:
# MAGIC
# MAGIC - 1,780 narrative chunks.
# MAGIC - 10,695 table records in total.
# MAGIC - 875 complete-table records.
# MAGIC - 9,820 individual table-row records.
# MAGIC
# MAGIC The complete-table and table-row counts must reconcile to the table total,
# MAGIC and narrative plus table records must reconcile to the corpus total.

# COMMAND ----------

total_count = corpus_df.count()

content_type_counts = {
    row["content_type"]: row["record_count"]
    for row in (
        corpus_df.groupBy("content_type")
        .agg(F.count("*").alias("record_count"))
        .collect()
    )
}

record_type_counts = {
    row["record_type"]: row["record_count"]
    for row in (
        corpus_df.groupBy("record_type")
        .agg(F.count("*").alias("record_count"))
        .collect()
    )
}

narrative_count = content_type_counts.get("narrative", 0)
table_count = content_type_counts.get("table", 0)
complete_table_count = record_type_counts.get("table", 0)
table_row_count = record_type_counts.get("table_row", 0)

display(
    corpus_df.groupBy("content_type", "record_type")
    .agg(F.count("*").alias("record_count"))
    .orderBy("content_type", "record_type")
)

record_check(
    "Total corpus row count matches baseline",
    total_count == EXPECTED_COUNTS["total"],
    f"Actual: {total_count:,}; expected: {EXPECTED_COUNTS['total']:,}",
)

record_check(
    "Narrative chunk count matches baseline",
    narrative_count == EXPECTED_COUNTS["narrative"],
    (f"Actual: {narrative_count:,}; expected: {EXPECTED_COUNTS['narrative']:,}"),
)

record_check(
    "Total table record count matches baseline",
    table_count == EXPECTED_COUNTS["table"],
    f"Actual: {table_count:,}; expected: {EXPECTED_COUNTS['table']:,}",
)

record_check(
    "Complete-table record count matches baseline",
    complete_table_count == EXPECTED_COUNTS["complete_tables"],
    (
        f"Actual: {complete_table_count:,}; "
        f"expected: {EXPECTED_COUNTS['complete_tables']:,}"
    ),
)

record_check(
    "Individual table-row count matches baseline",
    table_row_count == EXPECTED_COUNTS["table_rows"],
    (f"Actual: {table_row_count:,}; expected: {EXPECTED_COUNTS['table_rows']:,}"),
)

record_check(
    "Content-type counts reconcile to total corpus count",
    narrative_count + table_count == total_count,
    (f"Narrative + table: {narrative_count + table_count:,}; total: {total_count:,}"),
)

record_check(
    "Table record types reconcile to total table count",
    complete_table_count + table_row_count == table_count,
    (
        f"Complete tables + table rows: "
        f"{complete_table_count + table_row_count:,}; "
        f"table total: {table_count:,}"
    ),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Validate filing coverage
# MAGIC
# MAGIC The initial processing run covered eight companies and their latest 10-K and
# MAGIC 10-Q filings. Every expected ticker/form combination must be represented.

# COMMAND ----------

expected_filing_pairs = [
    (ticker, form) for ticker in EXPECTED_TICKERS for form in EXPECTED_FORMS
]

expected_filing_df = spark.createDataFrame(
    expected_filing_pairs,
    ["ticker", "form"],
)

actual_filing_pairs = corpus_df.select("ticker", "form").distinct()

missing_filing_pairs = expected_filing_df.join(
    actual_filing_pairs,
    ["ticker", "form"],
    "left_anti",
)

unexpected_filing_pairs = actual_filing_pairs.join(
    expected_filing_df,
    ["ticker", "form"],
    "left_anti",
)

missing_filing_count = missing_filing_pairs.count()
unexpected_filing_count = unexpected_filing_pairs.count()

record_check(
    "All expected ticker and filing-form combinations are present",
    missing_filing_count == 0 and unexpected_filing_count == 0,
    (
        f"Missing combinations: {missing_filing_count}; "
        f"unexpected combinations: {unexpected_filing_count}"
    ),
)

distinct_filing_count = (
    corpus_df.select("ticker", "form", "accession_number").distinct().count()
)

record_check(
    "Corpus contains the expected number of distinct filings",
    distinct_filing_count == 16,
    f"Actual: {distinct_filing_count}; expected: 16",
)

display(
    corpus_df.groupBy("ticker", "form", "content_type", "record_type")
    .agg(F.count("*").alias("record_count"))
    .orderBy("ticker", "form", "content_type", "record_type")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Validate source-file and processing lineage
# MAGIC
# MAGIC Each processed record must retain its original Volume path, source checksum,
# MAGIC processing version, Docling version, processing run ID, and processing time.

# COMMAND ----------

distinct_source_files = corpus_df.select("source_file_path").distinct().count()
distinct_processing_runs = corpus_df.select("processing_run_id").distinct().count()
distinct_processing_versions = corpus_df.select("processing_version").distinct().count()
distinct_docling_versions = corpus_df.select("docling_version").distinct().count()

record_check(
    "All expected source filing paths are represented",
    distinct_source_files == 16,
    f"Distinct source paths: {distinct_source_files}; expected: 16",
)

record_check(
    "Processing run lineage is consistent",
    distinct_processing_runs == 1,
    f"Distinct processing run IDs: {distinct_processing_runs}",
)

record_check(
    "Processing version is consistent",
    distinct_processing_versions == 1,
    f"Distinct processing versions: {distinct_processing_versions}",
)

record_check(
    "Docling version is consistent",
    distinct_docling_versions == 1,
    f"Distinct Docling versions: {distinct_docling_versions}",
)

display(
    corpus_df.groupBy(
        "processing_version",
        "docling_version",
        "processing_run_id",
    ).agg(
        F.count("*").alias("record_count"),
        F.countDistinct("source_file_path").alias("source_file_count"),
        F.min("processed_at").alias("first_processed_at"),
        F.max("processed_at").alias("last_processed_at"),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Review corpus distribution and content sizes
# MAGIC
# MAGIC These summary views provide a final inspection of the processed retrieval
# MAGIC corpus. They are informational and do not introduce additional pass/fail
# MAGIC thresholds.

# COMMAND ----------

display(
    corpus_df.groupBy("content_type", "record_type")
    .agg(
        F.count("*").alias("record_count"),
        F.round(F.avg(F.length("content")), 0).alias("avg_content_chars"),
        F.min(F.length("content")).alias("min_content_chars"),
        F.max(F.length("content")).alias("max_content_chars"),
    )
    .orderBy("content_type", "record_type")
)

display(
    corpus_df.groupBy("ticker", "form")
    .agg(
        F.count("*").alias("record_count"),
        F.countDistinct("source_file_path").alias("source_file_count"),
        F.countDistinct("content_type").alias("content_type_count"),
    )
    .orderBy("ticker", "form")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Validation summary
# MAGIC
# MAGIC The notebook fails if any validation check fails.

# COMMAND ----------

results_df = spark.createDataFrame(validation_results)

display(results_df)

total_checks = len(validation_results)
passed_checks = sum(1 for result in validation_results if result["status"] == "PASS")
failed_checks = total_checks - passed_checks

print(f"Total checks: {total_checks}")
print(f"Passed: {passed_checks}")
print(f"Failed: {failed_checks}")

print(f"Total corpus records: {total_count:,}")
print(f"Narrative chunks: {narrative_count:,}")
print(f"Table records: {table_count:,}")
print(f"  Complete tables: {complete_table_count:,}")
print(f"  Individual table rows: {table_row_count:,}")
print(f"Distinct filings: {distinct_filing_count}")
print(f"Distinct source files: {distinct_source_files}")

if failed_checks:
    failed_names = [
        result["check"] for result in validation_results if result["status"] == "FAIL"
    ]
    raise AssertionError(f"SEC document processing validation failed: {failed_names}")

print("SEC document processing validation completed successfully.")
