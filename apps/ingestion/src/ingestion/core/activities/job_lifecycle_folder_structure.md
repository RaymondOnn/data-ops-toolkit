# Task Lifecycle Folder Structure & Process

This document outlines the folder-based state management that powers the job lifecycle inside the ingestion orchestrator. The pipeline uses the file system as a definitive source of truth to manage running jobs, recover from crashes, and signal progress.

## Global Workspace Structure

The core ingestion engine relies on a standardized `workspace_dir` (configured by the `ExecutionContext`), which acts as the root for all state and data payload storage.

```text
workspace_dir/
├── active/        # In-flight jobs and their single-source-of-truth metadata.
├── data/          # Persistent/physical data vaults for staging data between stages.
├── signals/       # Zero-byte files acting as event notifications.
└── FAILED/        # Tasks that have crashed and await manual intervention or automatic retries.
```

---

## 1. Task Initialization

When a new ingestion job is triggered, the engine provisions a dedicated isolated space for its metadata in the `active/` directory.

**Folder Path:**
`active/{job_id}:{dataset_id}_{partition_date}/{run_id}/`

**Initial Files Created:**
1. `manifest.json`: Single source of truth tracking the current state, activity, and status. It is atomically updated throughout the job.
2. `*_config.json`: The specific runtime configuration for the job is moved from the active root into this dedicated run folder.

---

## 2. Execution and State Transitions

Tasks progress sequentially through an expected order of stages (e.g., `START` → `EXTRACT` → `TRANSFORM` → `LOAD` → `AUDIT` → `COMPLETE`).

During each activity execution:
1. **Check-In (`job.check_in`):** The orchestrator atomically overwrites `manifest.json` setting `status: "RUNNING"` and the `current_stage`.
2. **Parallelization & Heuristics:**
   - **Databases:** Uses the **Cell-Budget heuristic** (~20M cells/worker) to determine concurrency without OOMing Ray workers.
   - **Files:** Uses **Greedy Bin-Packing (LPT)** to balance byte-load and **Intra-file Slicing** if workers exceed file counts.
3. **Data Storage:** Data processing produces physical files. These large files are strictly stored in the `data/` vault to keep the metadata directories lightweight (ADR 001).
   **Data Folder Naming Convention (Deterministic):**
   `data/{job_id}/{dataset_id}/{run_id}/{stage_name}/`
   *Example:* `data/sales_ingest/orders/20240320-120000-abcd1234/extract/`
4. **The Physical Handshake:**
   As soon as a activity cleanly finishes, the system creates a **relative symlink** in the active folder named identically to the activity (e.g., `active/.../{run_id}/extract`) pointing to the physical data vault.
   *Decision: Portability.* By using relative symlinks, the task folder remains portable across different mount points or containerized environments.
5. **The Signal Handshake:**
   The job drops zero-byte files inside `signals/{run_id}.sync` (heartbeat) or `{run_id}.done` (terminal) to notify the Orchestrator's `SignalScanner`.

```mermaid
sequenceDiagram
    participant O as Orchestrator / Executor
    participant AR as Active Root (active/)
    participant AJ as Task Folder (active/{job_id...}/)
    participant S as Signals (signals/)
    participant D as Data Vault (data/)

    Note over O,AR: Phase 1: Provisioning
    O->>AR: Seed {job_id}_{run_id}_config.json

    Note over O,AJ: Phase 2: Task Initialization (Lazy Folder Creation)
    O->>AJ: Create Folder active/{job_id}:{dataset}_{date}/{run_id}
    O->>AJ: Create / Seed manifest.json (status=RUNNING)
    O->>AR: Move config.json -> AJ: {job_id}_{run_id}_config.json

    loop For Every Step (Extract, Transform, Load...)
        Note over O,AJ: Step Check-in (Atomic Status Update)
        O->>AJ: Update manifest.json (current_stage=NAME, status=RUNNING)

        Note over O,D: Processing Activity Logic (Parallel Ray Workers)
        O->>D: Write payload to data/{job}/{ds}/{run}/{activity}/

        Note over O,AJ: Step Sign-off (Atomic Write)
        O->>AJ: Write directory marker (e.g., /extract)
        O->>AJ: Update manifest.json (metrics, status=SUCCESS)

        Note over O,S: External Notification
        O->>S: Touch signals/{run_id}.sync
    end

    Note over O,AJ: Phase 3: Finalization
    O->>AJ: Finalize manifest (status=COMPLETED)
    O->>AJ: Relocate/Cleanup (active/ -> COMPLETED/ or FAILED/ or Deleted)
```

---

## 3. Terminal Transitions

When the continuous forward progression breaks or ceases, the job folder relocates or is destroyed.

### Interruption (Hold and Failure)

If a activity results in an unhandled exception or encounters an intentional barrier (e.g., hitting rate limits, locked dependency), the active job folder is physically relocated into a corresponding root:

* **HOLD:** `HOLD/{job_id}/{run_id}/`
* **FAILED:** `FAILED/{job_id}/{run_id}/`

*Notice the hierarchy simplifies since we no longer rely on `{dataset}_{date}` composite keys in the terminal hierarchies.*

The orchestrator’s `Janitor` will occasionally run a "sweep" routine across the `HOLD/` and `FAILED/` directories. If a stopped job's state allows it to resume, the orchestrator pulls its `manifest.json`, reconstructs the state context, and re-queues it back into the Active structure.

### Expiry and Garbage Collection

If a job reaches `COMPLETE`, or has stagnated beyond its TTL (Time-To-Live), the `Janitor` triggers physical cleanup:
1. The `active` folder tree for the `run_id` is permanently deleted.
2. The orchestrator walks the `data/` trees looking for files prefixed with `{job_id}_*` and purges those corresponding raw payloads.

## 4. End of Lifecycle: The `CompleteStep`

Assuming a job runs successfully through the entire pipeline and finishes its final activity (`CompleteStep`), the system reaches a "Zero-Footprint" (or minimized footprint) state for that run.

**What you will see on disk immediately after `CompleteStep`:**

```text
workspace_dir/
├── active/
│   └── {job_id}:{dataset_id}_{partition_date}/
│       └── {run_id}/
│           ├── manifest.json       (status=COMPLETED)
│           └── {job_id}_{run_id}_config.json
├── data/                           (Intermediate extract/transform data purged)
├── signals/
│   └── {run_id}.done               (Deep-sync completion signal)
└── archive_base_path/              (If archival is enabled)
    └── {job_id}/
        └── {run_id}/
            ├── extract/            (Persisted raw data)
            └── transform/          (Persisted transformed data)
```

1. **The Active Folder remains:** `active/{job_id}:{dataset_id}_{partition_date}/{run_id}/` is kept alive until it naturally expires (TTL) or is swept by the Janitor.
2. **Inside the Active Folder:** You will still see the `manifest.json` (with its status as `COMPLETED`/`FINISH`) and the `config.json`.
3. **Cleaned Intermediate Data:** The `extract` and `transform` physical data directories (and their symlinks) are intentionally purged from the local high-speed disk to reclaim space.
4. **Archived Data:** If archiving was enabled in the job context, the data that was in `data/extract` and `data/transform` is safely moved to the long-term object store (e.g., S3 or a local archive path).
5. **Final Signal:** A heavy sync signal is dropped at `signals/{run_id}.done` to notify observers that the job has completely finished.

---

## Complete Lifecycle Flow

```mermaid
graph TD
    Trigger((Task Triggered)) --> Queue[Diskcache: PENDING]

    subgraph "Execution (active/)"
        Queue --> Executor[Executor Picks Up: PROVISIONING]
        Executor --> Init[Task.from_path: Rehydrate]
        Init --> Process[Task.execute: RUNNING]
        Process --> Mark[Marker + Update Manifest: SUCCESS]
    end

    %% State Transitions
    Process -- "Circuit Breaker / Resource Limit: BLOCKED / DEFERRED" --> HOLD_PROC[Move to HOLD/]
    Process -- "Fatal Exception / Retries Exhausted: FAILED" --> FAIL_PROC[Move to FAILED/]
    Mark -- "Final Step Done" --> COMP_PROC[Move to COMPLETED/]

    subgraph "Terminal & Intermediate States"
        HOLD_PROC --> H[HOLD Folder]
        FAIL_PROC --> F[FAILED Folder]
        COMP_PROC --> C[COMPLETED Folder]
    end

    subgraph "The Zombie Zone"
        Process -- "Silent Death / SIGKILL" --> Zombie[Zombie: Stays in active/ as RUNNING]
    end


    %% Recovery / Manual Intervention
    H -- "Resource Available / Manual Resume" --> Resume[Move back to active/]
    Resume --> Queue

    F -- "Developer Fix + Retry" --> Retry[Move back to active/ & Reset Manifest]
    Retry --> Queue

    Zombie -- "Discovery via Recovery Scan + Auto Resume" --> Retry[Move back to active/ & Reset Manifest]


    %% Cleanup
    C --> Janitor[Janitor: TTL Cleanup]
    F -- "TTL Expired" --> Janitor
    H -- "TTL Expired" --> Janitor
```
