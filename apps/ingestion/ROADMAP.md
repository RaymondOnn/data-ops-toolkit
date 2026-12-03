# Architecture Roadmap & Solution Catalog

This document is not an aspirational wishlist. It is a catalog of reusable architectural solutions designed for enterprise data systems, documenting specific production needs, operational trade-offs, and implementation readiness.

### The Standing Architectural Rule
The repository is always shippable. Deferred features live only in this catalog—never as half-wired stubs or dangling `TODO` comments in production code paths. When a solution is pulled from this roadmap, it enters the codebase whole: production code, automated test suite, and a dedicated decision record in `DESIGN.md`.

---

## Solutions Matrix

| Feature | When I'd Reach For This | Why It Matters | Rough Effort | Status |
| :--- | :--- | :--- | :--- | :--- |
| **Distributed Ray Worker Isolation** | When running heterogeneous multi-dataset batch extractions on shared compute. | Prevents worker crashes (OOMs) from terminating the parent orchestrator process. | Large | **SHIPPED** |
| **Polars Chunked Generator Engine** | When processing wide or high-cardinality datasets exceeding single-node RAM. | Binds memory consumption to a fixed cell-budget without intermediate serialization overhead. | Medium | **SHIPPED** |
| **In-Memory Ray Reconciliation** | When high concurrency saturates filesystem inode polling loops. | Sub-millisecond state transitions using native non-blocking `ray.wait` primitives. | Medium | **SHIPPED** |
| **Stateless Quarantine & Circuit Breakers** | When source systems produce unannounced schema mutations or intermittent data corruption. | Protects analytical sinks from dirty data while halting pipelines before massive SLA corruption. | Medium | **SHIPPED** |
| **Deterministic Data Vault & Symlinking** | When executing multi-activity DAGs across distributed nodes requiring forensic persistence. | Guarantees activity reproducibility and enables zero-copy inter-activity data handoffs via relative symlinks. | Medium | **SHIPPED** |
| **Shared Diskcache Circuit Breaker** | When external API or database services experience intermittent outages. | Fails fast across all concurrent Ray workers when a dependency trips, preventing thundering herd spikes. | Small | **SHIPPED** |
| **CDC Ingestion with `CheckpointType.LSN_OFFSET`** | When source tables require sub-minute sync latency rather than scheduled polling windows. | Eliminates batch query extraction load on transactional databases using Postgres LSN / MySQL binlogs. | Large | Backlog |
| **Lakehouse Sinks (Apache Iceberg / Delta Lake)** | When migrating from raw Parquet staging to an ACID lakehouse architecture. | Enables time-travel queries, schema evolution, and ACID partition compaction without warehouse lock-in. | Medium | Backlog |
| **Mid-Activity Partition Manifest Flushing** | When running multi-week catch-up extractions with high risk of mid-run worker preemption. | Persists partition progress incrementally so preemption on partition 40/50 only reruns partition 40. | Small | Backlog |
| **AuditStage Re-activation & Count Assertion** | When pipeline compliance requires automated pre-publish sanity verification. | Asserts staging row count equals extracted row count and halts publish if deviation exceeds threshold. | Small | Backlog |
| **Backfill Mode (`LoadMode.BACKFILL`)** | When upstream source bug fixes require re-ingesting historical partition windows. | Overrides checkpoint watermarks across a bounded date range and uses `DELETE_INSERT` merge semantics. | Small | Backlog |
| **Dry-Run Simulation Mode (`--dry-run`)** | When validating complex YAML pipeline alterations against production environments. | Renders templates, verifies pre-flight credentials, and outputs execution plans without mutating storage. | Small | Backlog |
| **Dual-Write / Shadow Sinks** | When conducting canary migrations between database clusters. | Writes to primary and secondary sinks concurrently, verifying row count parity without breaking pipelines. | Medium | Backlog |
| **Pre-Activity Assertion Hooks (`HookType.CHECK`)** | When downstream processing depends on upstream external data readiness. | Executes a lightweight SQL query check before extraction, aborting early if upstream partition is empty. | Small | Backlog |
| **Per-Partition Transform Drop Ratio Alerts** | When transform steps contain complex multi-table joins prone to silent record loss. | Computes `rows_out / rows_in` per partition and raises warnings or rolls back if drop ratio breaches threshold. | Small | Backlog |
| **Activity Timeouts (`timeout_seconds`)** | When pulling from unreliably paginated external vendor APIs. | Enforces per-activity execution budgets and moves runaway tasks to `HOLD/` instead of blocking Ray workers. | Small | Backlog |

---

## Architectural Triggers: When to Build Deferred Solutions

### 1. CDC Ingestion with `CheckpointType.LSN_OFFSET`
- **When I'd reach for this**: When OLTP database extraction (Postgres/MySQL) begins impacting production query latency during daytime business hours.
- **Architectural Seam**: Implemented as a `CDCExtractor` in `apps/ingestion/src/ingestion/core/activities/extract/execution/`, consuming WAL events, mapping soft deletes via `_is_deleted`, and saving confirmed LSNs to `PartitionExtracted`.

### 2. Lakehouse Sinks (Apache Iceberg / Delta Lake)
- **When I'd reach for this**: When target analytics teams require ACID transactions, partition-level time travel, and concurrent upserts without relying on ClickHouse table replacement strategies.
- **Architectural Seam**: Implemented as a new `StorageSink` subclass registered under `ServiceFactory.get_sink(type="delta")`, utilizing the native Rust `deltalake` library or `databricks-sql-connector`.

### 3. Mid-Activity Partition Manifest Flushing
- **When I'd reach for this**: When jobs regularly execute multi-week historical catch-ups across 30+ partition dates and cannot afford a full activity restart if an infrastructure node restarts.
- **Architectural Seam**: In `ExtractActivity._execute()`, invoke `task.update_manifest()` after each completed partition loop, persisting committed partition payloads incrementally.

### 4. AuditStage Re-activation
- **When I'd reach for this**: When financial or regulatory data contracts require hard mathematical proof that zero rows were dropped between extraction and publication.
- **Architectural Seam**: Wire `apps/ingestion/src/ingestion/core/activities/audit/activity.py` as an optional step between `write` and `publish`, executing `SELECT COUNT(*)` on staging vs extracted metadata counts.
