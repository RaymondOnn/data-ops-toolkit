# Architecture Decision Records (ADRs)

This document is the authoritative architectural centerpiece for the data ingestion engine. It consolidates all architectural decision records, engineering trade-offs, and design boundaries of the system.

---

## ADR-001: Chunked Generator Execution vs. Monolithic Stage-Orientation

### Context
In distributed ETL systems, pipelines balance two execution topologies:
1. **Monolithic Step-Gated DAGs**: A step reads an entire dataset or partition into memory, processes it, and dumps the full batch to disk before the next step starts.
2. **Streaming / Chunked Pipelines**: Records flow chunk-by-chunk through extraction, transformation, and staging before final synchronization.

Processing 10M–50M+ rows or "wide" schemas (50–100+ columns) in Python causes Out-Of-Memory (OOM) crashes under worker container ceilings (2 GB). Python's default memory allocator (`pymalloc`) suffers heap fragmentation when handling large arrays. Conversely, row-level streaming DAGs (e.g., Flink/Kafka) introduce excessive operational overhead and serialization latency for analytical batch workloads.

### Decision
We use a **chunked generator model within isolated Ray actor activities**:
- In `ExtractActivity`, extractors yield 2-tuples of Polars DataFrames: `(clean_df, quarantine_df)` in discrete batches.
- Batch size is bounded dynamically by a "Cell-Budget" heuristic (~20M total cells per worker: $\text{rows} = \frac{20{,}000{,}000}{\text{columns}}$).
- Each clean chunk is immediately exported as an immutable Parquet slice (`part_{i:04d}.parquet`) in the deterministic data vault (`data/{job_id}/{dataset_id}/{run_id}/{step_id}/`).
- Downstream `TransformActivity` consumes these chunks via Polars `LazyFrame` scans rather than loading full tables into memory.

### Alternatives Considered
- **Full In-Memory Ingestion**: Read entire dataset into a single Polars/Pandas DataFrame.
  * *Rejected*: Causes worker container OOMs; crashes lose 100% of accumulated extract work.
- **Row-Level Event Streaming (Kafka/Flink)**:
  * *Rejected*: High infrastructure footprint; breaks partition-level idempotency and audit manifests.

### Consequences
- **Positive**: Memory usage remains strictly bounded regardless of total partition size. A 100 GB table consumes no more RAM than a single chunk batch.
- **Negative**: Cross-chunk transformations (e.g., global rank, global deduplication without an index) require an explicit intermediate shuffle or a disk-backed Polars sort phase.

---

## ADR-002: In-Memory Ray Task Reconciliation (Deprecating the Filesystem EventBus)

### Context
Previous versions used zero-byte signal files (`.sync`, `.done`, `.fail`, `.blocked`) written to a `.workspace/signals/` directory as an asynchronous IPC bus, scanned by a polling `SignalScanner` loop.

Under high concurrency (dozens of Ray workers finishing tasks simultaneously), filesystem polling introduced:
1. Sub-second latency bottlenecks in task transitions.
2. Inode saturation and file descriptor exhaustion on local/NFS mounts.
3. Race conditions between signal deletion and subsequent state sweeps.

### Decision
**Deprecate and remove filesystem signal coordination (`signals.py`) in favor of direct in-memory Ray reconciliation**:
- The orchestrator maintains an active task registry: `_ref_to_run_id: dict[ray.ObjectRef, str]`.
- Task completion is detected via non-blocking Ray primitives:
  ```python
  ready_refs, _ = ray.wait(
      list(self.active_tasks.values()), num_returns=len(self.active_tasks), timeout=0.0
  )
  ```
- Ready tasks are dereferenced (`ray.get(ref)`), and their structured `TaskResult` is passed directly to outcome handlers (`SuccessOutcome`, `FailedOutcome`, `BlockedOutcome`).
- Manifests and `StateHub` are updated immediately in memory and flushed to ClickHouse without writing or polling zero-byte signal files.

### Alternatives Considered
- **External Message Broker (Redis Pub/Sub / RabbitMQ)**:
  * *Rejected*: Adds external infrastructure dependencies for what is fundamentally an intra-node/intra-cluster orchestration handshake.
- **Retaining Filesystem Signals with Polling**:
  * *Rejected*: Excessive disk IO overhead; difficult to maintain across distributed ephemeral Kubernetes pods.

### Consequences
- **Positive**: Sub-millisecond state transitions: zero polling latency. Complete elimination of filesystem race conditions, dangling signal markers, and file descriptor leaks.
- **Negative**: Operators cannot inspect in-flight task status via `ls -la signals/` in a terminal; diagnostics must be queried via the CLI (`status`, `doctor`) or the ClickHouse execution log.

---

## ADR-003: Deterministic Data Vault & Relative Symlinking

### Context
In multi-step pipelines (`Extract` → `Transform` → `Write` → `Publish`), passing large intermediate datasets between steps frequently causes redundant IO, duplicate copying, or fragile "latest folder" searches.

### Decision
We implement a **Deterministic Data Vault** combined with an **Active Path Relative Symlink**:
- Data files are stored strictly by run identity: `data/{job_id}/{dataset_id}/{run_id}/{step_id}/`.
- As soon as a step completes cleanly, the engine creates a relative symlink inside the active workspace:
  `.workspace/active/{job}:{dataset}_{date}/{run_id}/{step_id}` pointing to `../../../../data/...`.

### Alternatives Considered
- **Direct Inter-Worker Network Pointers**: Workers pass network handles or object IDs directly.
  * *Rejected*: If downstream steps fail, raw intermediate artifacts are lost from memory and cannot be forensically inspected.

### Consequences
- **Positive**: Stages consume data from standard paths without knowing upstream physical timestamps.
- **Positive**: Symlinks are relative, ensuring the entire workspace can be archived, moved across mount points, or inspected in Kubernetes containers without broken absolute links.

---

## ADR-004: Step-Based Declarative Configuration (OmegaConf + Msgspec)

### Context
Data pipelines require argument parsing, credential injection, retry policies, and staging table management. Writing bespoke Python driver scripts leads to inconsistent implementations. Legacy configurations used flat YAML schemas (`extract:`, `load:`) that failed when a dataset required multiple transform passes or custom hook injections.

### Decision
Pipelines are defined declaratively in environment-layered YAML files (`config/jobs/{job_id}/config.yaml`) validated by strict `msgspec.Struct` models. Stages are declared as composable steps:

```yaml
default:
  job:
    source:
      connection: ${service:mock_data_folder}
    target:
      connection: ${service:clickhouse}
datasets:
  orders:
    mode: snapshot
    destination: "TEST.ORDERS"
    primary_keys: [order_id]
    steps:
      - id: "extract_{job_id}_{dataset_id}"
        call: extract
        with:
          object: sample_orders.csv
          batch_size: 50000
      - id: "normalize_{dataset_id}"
        call: transform
        inputs:
          raw: "{steps.extract_{job_id}_{dataset_id}.artifact_folder}"
        with:
          steps:
            - id: add_audit_cols
              type: sql
              from: raw
              select: ["ORDER_ID", "CUSTOMER_ID", "AMOUNT", "STATUS"]
      - call: write
      - call: publish
```

- **Placeholder Binding**: Inputs explicitly reference prior step outputs via `{steps.<id>.<output>}` or `{upstream.<field>}`.
- **Environment Layering**: Configs inherit hierarchically: `defaults.yaml` → `job.yaml` → dataset overrides → environment layers (`local`, `dev`, `prod`).

### Alternatives Considered
- **Code-as-Configuration (e.g., pure Airflow DAG files)**:
  * *Rejected*: Tightly couples business transformation logic with orchestration machinery.

### Consequences
- **Positive**: 90% of datasets require zero Python code; configuration changes are reviewed via concise git diffs.
- **Negative**: Dynamic loops with complex condition trees cannot be expressed in pure YAML. They require implementing a custom `Transformer` strategy in Python and invoking it by key.

---

## ADR-005: Stateless QuarantineHandler, Consistent Schema Packing, and Circuit-Breaking

### Context
Dirty data (null primary keys, type coercion errors, unexpected column additions) must not crash production pipelines. However, silently discarding records causes audit compliance failures, while writing malformed records into database tables triggers DDL syntax errors and schema mismatches.

### Decision
We implement a three-part quarantine and circuit-breaking architecture:
1. **Stateless `QuarantineHandler`**: Classmethods accept batches of dirty Polars DataFrames and persist them in a single flush without keeping internal state, making it thread-safe across Ray workers.
2. **Consistent Schema via JSON Packing (`consistent_schema=True`)**:
   `QuarantineHandler._prepare_dataframe()` encodes all arbitrary, drifting, or malformed columns into a single JSON-encoded string column (`raw_data`).
   Every quarantine table receives an immutable 4-column schema:
   $$\Big[\texttt{\_\_row\_id}, \;\; \texttt{quarantine\_reason}, \;\; \texttt{quarantine\_timestamp}, \;\; \texttt{raw\_data}\Big]$$
3. **Circuit-Breaking Thresholds (`QuarantineThresholdExceeded`)**:
   `QuarantineConfig` defines `max_error_pct` (default 5%) and `max_error_count`. If breached, the handler writes the audit records and raises `QuarantineThresholdExceeded`, halting downstream steps immediately and relocating the run to `FAILED/`.

### Alternatives Considered
- **Dead-Letter Queue via Cloud SQS/Kafka**:
  * *Rejected*: Introduces external queue infrastructure dependencies. Violates local reproducibility.

### Consequences
- **Positive**: Upstream schema modifications never fail quarantine table inserts. Downstream reporting is protected from mass data corruption.
- **Negative**: Reprocessing quarantined data requires unpacking the JSON `raw_data` field after fixing upstream defects.

---

## ADR-006: Distributed Circuit Breaker Registry (Ray Named Actor + Worker TTL Cache + Health Snapshots)

### Context
When an external database (Oracle, Postgres, ClickHouse) or object storage system experiences an outage, 50 parallel Ray workers attempting to connect simultaneously trigger a thundering herd problem.

In multi-node EC2 or Kubernetes (KubeRay) clusters, workers run on separate machines with isolated local disks. Local disk caches (e.g. SQLite-backed `Diskcache`) fail to share state across nodes, and running SQLite over networked filesystems (NFS/AWS EFS) leads to lock contention and corruption. Introducing external coordinators (Redis, Consul, etcd) violates our zero-external-service operational constraint.

### Decision
We use a hybrid coordination model:
1. **Ray Named Actor (`service_monitor`)**: Serves as the central, lock-free registry across all EC2 nodes and K8s pods using Ray's native cluster RPC transport.
2. **Worker-Side Read Cache (TTL)**: Workers maintain an in-RAM TTL cache (default 2s) for circuit states. 99.9% of circuit checks execute locally in `<0.001ms`, eliminating actor RPC bottlenecks. Mutations (recording a failure or tripping a breaker) immediately invalidate the local cache.
3. **Cold-Start Persistence via Health Snapshots**: When a breaker trips to `OPEN`, the actor writes an atomic JSON snapshot (`.workspace/health/{name}.json`). On driver/cluster restart, `setup()` hydrates initial breaker states from these artifacts without probing downstream networks.
4. **Local Fallback for Testing & CLI**: When Ray is not running (unit tests, `ingest doctor`), `ServiceMonitor` runs directly against an in-memory `LocalServiceRegistry` in pure Python RAM.

### Alternatives Considered
- **Local In-Memory Breaker on Worker Node**:
  * *Rejected*: Each worker process evaluates failures in isolation; 50 workers still hit the failing database 150 times.
- **Diskcache (SQLite) over Shared Network Disk (NFS/EFS)**:
  * *Rejected*: POSIX file locks on network storage cause lock deadlocks, timeouts, and SQLite corruption under high concurrency.
- **External Coordinator (Redis / Consul)**:
  * *Rejected*: Adds infrastructure overhead and failure domains for a self-contained pipeline.
- **Naive Ray Actor (Query on Every Call)**:
  * *Rejected*: 50 workers processing 50 chunks/sec generate 2,500 RPCs/sec to a single Python actor, adding 1ms latency to every chunk and creating a head-of-line blocking bottleneck.

### Consequences
- **Positive**: Native multi-node deployment on EC2 and Kubernetes with zero external dependencies; sub-millisecond local checks via TTL cache; cold-start outage durability via health artifacts; sub-millisecond unit test execution.
- **Negative**: Circuit breaker state propagation across workers has a bounded latency window equal to the local TTL (default 2 seconds).

---

## ADR-007: Zombie Task Reclamation Logic

### Context
In distributed environments, Ray worker processes can be silently terminated by the Linux OOM killer (`SIGKILL`) or spot instance preemption without executing cleanup blocks or updating manifests.

### Decision
The `TaskManager.recover_zombie_tasks()` loop periodically compares the in-memory `StateHub` (which tracks tasks in `RUNNING` state) against Ray's cluster worker registry:
- If a task is marked `RUNNING` but its corresponding Ray ObjectRef has disappeared or timed out past the heartbeat threshold (5 minutes), the task is declared a **Zombie**.
- The orchestrator resets the task status to `PENDING` in the workspace and re-queues it for dispatch.

### Consequences
- **Positive**: Recovers from ungraceful worker termination without manual human intervention.
- **Negative**: Tasks must be strictly idempotent to avoid duplicate records upon re-execution.

---

## ADR-008: Zero-Footprint Local Disk Protocol

### Context
Processing large pipelines across multiple datasets quickly fills high-speed local NVMe storage if intermediate Parquet files are kept indefinitely.

### Decision
The `ArchiveStage` reclaims local disk space immediately after `WriteActivity` confirms staging persistence and `PublishActivity` commits to ClickHouse:
- Physical Parquet files in `data/{job}/{dataset}/{run}/` are transferred to S3/Cloud storage with Content-Addressable Storage (CAS) SHA-256 deduplication.
- Local intermediate files are unlinked, keeping local disk consumption constant regardless of historical run volume.

### Consequences
- **Positive**: Enables single-node runners and small Kubernetes volumes to process multi-terabyte pipelines.
- **Negative**: Forensic debugging of historical runs requires pulling artifacts back down from S3 if local retention has expired.

---

## ADR-009: Pluggable Extensibility Seams (Databricks, Delta Lake, ClickHouse)

### Context
The platform must support new data sinks and storage targets (e.g., Databricks, Delta Lake, Snowflake, Apache Iceberg) without modifying orchestrator scheduling or step execution lifecycles.

### Decision
We establish interface boundaries via Python `Protocol` and `ABC` classes registered in `ServiceFactory`:
- **Databases & Sinks**: Implement the `Sink` protocol (`stage` and `promote` methods) in `apps/ingestion/src/ingestion/services/`.
  - *Databricks / Delta Lake*: Integrates via `databricks-sql-connector` (SQL Warehouse `COPY INTO` / `MERGE`) or native Rust `deltalake` (`write_deltalake`).
- **Sources**: Implement `Source` (`fetch_df`, streaming generator).
- **Activities**: Subclass `Activity[TConfig]` with `@Activity.register(key="activity_type")`.

### Consequences
- **Positive**: New databases and steps plug in with zero modifications to the core orchestrator.
- **Negative**: Strict adherence to the `Sink`/`Source` protocol signature is mandatory.
