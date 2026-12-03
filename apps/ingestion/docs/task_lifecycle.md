# Distributed Task Lifecycle Architecture

This document defines the authoritative lifecycle of an ingestion task within the toolkit. It details the handshakes between the Orchestrator, Ray Workers, and the Telemetry subsystem.

## 1. The Four Pillars of State

The engine synchronizes state across four resilient layers:

1. **The Physical Layer (`active/`)**: The source of truth on disk. Contains `manifest.json` (progress, metrics, schemas) and `config.json` (runtime parameters).
2. **The Hot Cache (`StateHub`)**: An in-memory, `RLock`-protected registry in the Orchestrator for sub-millisecond scheduling decisions.
3. **In-Memory Reconciliation (`TaskManager`)**: Non-blocking `ray.wait` monitoring of worker handles (`ObjectRef`), replacing the deprecated filesystem signal bus (`signals/`).
4. **The Telemetry Tier (`ClickHouse`)**: Persistent SQL-based audit logs (`META.EXECUTION_LOG`) for historical reporting and observability.

---

## 2. Phase 1: Provisioning & Discovery

### 2.1 Triggering
Jobs are initiated via **Ad-hoc CLI** (`TriggerRuntime`) or the **Daemon Scheduler** (`DaemonRuntime`):
- **Trigger Mode**: Primary production mode. Executes specific jobs to completion, supporting external workflow engines (Airflow, Dagster, K8s CronJobs).
- **Daemon Mode**: Polls the metadata database for scheduled runs and executes background maintenance loops.

### 2.2 Workspace Seeding
The `Orchestrator` generates a deterministic `run_id` and provisions the workspace:
1. **Config Persistence**: The compiled `TaskContext` is serialized to `active/{identity}/{run_id}_config.json`.
2. **Manifest Creation**: An initial `manifest.json` is created with status `PROVISIONED`.
3. **State Registration**: The `StateHub` registers the task in memory and initiates the execution record.

---

## 3. Phase 2: Compute & Dispatch

### 3.1 Resource Costing
The `Compute` manager assigns a workload profile:
- **EXTRACT/WRITE**: `IO_INTENSIVE` (fractional CPU slots, streaming network/disk throughput).
- **TRANSFORM**: `CPU_INTENSIVE` (dedicated CPU core, high memory allocation).

### 3.2 Admission Heuristics
Before spawning a worker, the engine evaluates:
1. **Logical Capping**: Total active concurrency stays under configured CPU thresholds (e.g., 80% total cores).
2. **System Vitals**: Host CPU $< 90\%$ and available memory $> 15\%$.
3. **Backpressure**: If limits are exceeded, tasks remain in `WAITING` until capacity is reclaimed.

---

## 4. Phase 3: Distributed Execution

### 4.1 Ray Worker Initialization
When an actor is spawned, it performs local initialization:
- **Client Isolation**: Re-establishes database and storage clients locally so socket handles are never serialized across network boundaries.
- **JIT Secret Resolution**: Resolves credentials directly on the worker node.

### 4.2 Workload Sharding Heuristics
- **Cell-Budget Target**: Enforces ~20M cells per worker ($\text{rows} = \frac{20{,}000{,}000}{\text{cols}}$) to guarantee memory safety under 2 GB container ceilings.
- **Greedy Bin-Packing (LPT)**: Balances partition files by byte size to prevent tail latency.

---

## 5. Phase 4: In-Memory Reconciliation & Completion

### 5.1 Direct Return Handshake
As a activity completes:
1. **Manifest Commit**: The worker updates `manifest.json` on disk with row counts and schemas.
2. **Direct Result**: The worker returns a structured `TaskResult` object to Ray's object store.
3. **Reconciliation**: The Orchestrator's non-blocking `ray.wait()` call detects completion immediately:
   - On success: `SuccessOutcome` marks the activity complete and creates a relative symlink.
   - On failure: `FailedOutcome` extracts tracebacks and relocates the folder to `FAILED/`.
   - On service outage: `BlockedOutcome` trips the shared circuit breaker in `Diskcache`.

---

## 6. Lifecycle Flowchart

```mermaid
graph TD
    subgraph Orchestrator (Control Plane)
        T["Trigger (CLI / Airflow)"] --> P["Provision: active/ directory"]
        P --> S["StateHub (Hot Cache)"]
        S --> C{"Compute: Admission Check"}
        C -- "Saturated" --> Wait["Queue in WAITING"]
        C -- "Capacity Available" --> W["Spawn Ray Worker Actor"]
    end

    subgraph Ray Worker (Data Plane)
        W --> Init["Local Client & Secret Init"]
        Init --> Shard["Cell-Budget Batching"]
        Shard --> Exec["Activity Logic (Polars Streaming)"]
        Exec --> Manifest["Atomic manifest.json Update"]
        Exec --> Data["Export Parquet Slices to data/"]
    end

    subgraph Reconciliation (Control Plane)
        Manifest --> WaitRef["ray.wait() In-Memory Poll"]
        WaitRef --> Resolve{"Resolve TaskResult"}
        Resolve -- "Success" --> Sync["StateHub Deep Sync"]
        Resolve -- "Error" --> FAILED["Relocate to FAILED/"]
        Sync --> DB[("ClickHouse META.EXECUTION_LOG")]
    end
```

---

## 7. Summary of Activity Transitions

| Activity Status | Filesystem Location | State Registry | Next Action |
| :--- | :--- | :--- | :--- |
| **PROVISIONED** | `active/` | `PENDING` | Orchestrator Dispatch |
| **RUNNING** | `active/` | `RUNNING` | Ray Worker execution |
| **SUCCESS** | `active/` | `WAITING` | Move to next Step |
| **FAILED** | `FAILED/` | `FAILED` | Manual Resume or Forensic Analysis |
| **BLOCKED** | `HOLD/` | `BLOCKED` | Await Circuit Breaker reset |
| **COMPLETED** | `active/` (TTL) | `SUCCESS` | Janitor Cleanup / Archival |
