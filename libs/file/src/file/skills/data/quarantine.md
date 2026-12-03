# Quarantine Approaches for Semi-Structured & Non-CSV Formats

## Current State (Sprint N)
- **CSV (`return_quarantine=True`)**: Uses DuckDB `store_rejects=True` and `rejects_table=...` with `union_by_name=False`, reading one CSV file per `ReadUnit` and combining frames in Polars via `pl.concat(..., how="diagonal_relaxed")`.
- **JSON / JSONL / XML**: Currently rely on reader-level `ignore_errors=True` without structured row-level quarantine capture.

## Candidate Approaches for Next Sprint

### 1. JSONL (Line-Delimited JSON) — Raw-Line Read + Parse/Validate Split
- **How it works**: Read each file as raw lines (preserving line number and source path) using a control-character delimiter/quote/escape (`\x01`, `\x02`, `\x03`) so lines are not split or rejected as CSV.
- **Quarantine split**:
  - Check JSON validity / decode (`json_valid` in SQL or `str.json_decode` in Polars) and enforce expected schema/types.
  - Route invalid JSON lines or schema/type failures to `quarantine` with `raw_line`, `file_path`, `line_num`, and error reason; route valid rows to `clean`.
- **Pros / Cons**: Preserves exact bad lines without losing data; requires extra parsing/validation step vs. direct `read_json_auto`.

### 2. JSON & XML — Two-Stage Permissive Load + Cast/Rule Validation
- **How it works**: Ingest with permissive/string-friendly types or raw nested structs rather than dropping rows via `ignore_errors=True`, then apply explicit casts (`try_cast` / `try_strptime`) and validation rules.
- **Quarantine split**: Rows failing required casts or business/schema checks go to `quarantine` with error context; valid rows go to `clean`.
- **Pros / Cons**: Handles type mismatches and missing/bad fields cleanly; less effective when an entire XML/JSON document is syntactically broken before record extraction.

### 3. File / Archive-Member Level Quarantine for Broken Documents
- **How it works**: Wrap per-file/per-member parsing so a syntactically invalid XML or JSON file/archive entry does not crash the whole batch or vanish silently.
- **Quarantine split**: Emit a quarantine record at the file/member level (`source_path`, error message, optional snippet/checksum) while allowing healthy files/members to proceed.
- **Pros / Cons**: Essential for whole-document XML/JSON files with unclosed tags or truncated payloads; coarser than row-level quarantine.

### 4. Reference Pattern from Databricks (Auto Loader + Lakeflow Expectations)
- **Rescued & corrupt columns**: Auto Loader rescues unexpected/mismatched fields into `_rescued_data` and can capture unparseable records into `_corrupt_record` (or route bad files/records via `badRecordsPath`).
- **Flag-and-split quarantine**: Compute a boolean/rule flag (`is_quarantined`) aligned with data quality expectations and split into `clean` vs. `quarantine` outputs rather than silently dropping records.
