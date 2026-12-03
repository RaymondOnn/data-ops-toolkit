# Component Graph

```mermaid
graph TB
    subgraph CLI ["CLI / Interface Layer"]
        C_START["start (Daemon Mode)"]
        C_RUN["run (Trigger Mode)"]
        C_RESUME["resume (Recover)"]
        C_STOP["stop (Shutdown)"]
        C_CLEAN["clean (Maintenance)"]
        C_DOC["doctor (Diagnostics)"]
    end

    subgraph DAEMON ["Daemon Components (Always-On)"]
        RT["DaemonRuntime"]
        TRIG["TriggerManager"]
        CMD["CommandProcessor"]
        DJAN["DaemonJanitor"]
    end

    subgraph CORE ["Core Orchestration (The Controller)"]
        ORCH["Orchestrator"]
        TMGR["TaskManager (Dispatcher & Reconciler)"]
        SSTORE["StateStore (Auditor)"]
        COMP["Compute (Admission & Ray Manager)"]
        JAN["Janitor (Housekeeper)"]
    end

    subgraph STATE ["Physical & Logical State"]
        TASK["Task (Logical Identity)"]
        WS["TaskWorkspace (Filesystem API)"]
        CACHE["Hot Cache (StateHub)"]
        CB["Circuit Breaker (Diskcache)"]
        FS_ACTIVE["active/ (Workbench)"]
        FS_DATA["data/ (Deterministic Vault)"]
        FS_FAILED["FAILED/ (Quarantine)"]
    end

    subgraph WORKER ["Distributed Execution (Ray Data Plane)"]
        RAY["Ray Cluster / Local Runtime"]
        EXEC["Executor (Ray Worker Process)"]
        STAGES["Execution Stages (Extract, Transform, Write, Publish)"]
    end

    subgraph INFRA ["External Infrastructure"]
        CH["ClickHouse (Telemetry & Analytical Sink)"]
        DB_SRC["Source (Databases / Files / APIs)"]
        S3_OBJ["Storage (S3 / Local Vault)"]
    end

    %% CLI Interactions
    C_START --> RT
    C_RUN --> ORCH
    C_RESUME --> ORCH
    C_DOC --> CB

    %% Orchestrator Coordination
    ORCH --> TMGR
    ORCH --> SSTORE
    ORCH --> JAN
    RT --> ORCH

    %% Dispatching & Admission
    TMGR -- Admission Check --> COMP
    TMGR -- Check Health --> CB
    COMP -- spawn_worker --> RAY
    RAY -- Spawns --> EXEC

    %% Worker Execution Flow
    EXEC -- Reads Config --> WS
    EXEC -- Executes Step --> STAGES
    STAGES -- Stream Extracted / Transformed --> FS_DATA
    STAGES -- Load Staging / Target --> CH

    %% In-Memory Reconciliation Handshake (Replaces Deprecated Filesystem Signals)
    EXEC -.->|Return TaskResult| TMGR
    TMGR -- Reconciles Outcome --> SSTORE
    TMGR -- Success Handshake --> WS
    WS -- Relative Symlinks --> FS_ACTIVE

    %% Auditing & Maintenance
    SSTORE -- Manifest Sync --> CH
    JAN -- Quarantine Failures --> FS_FAILED
    JAN -- Reclaim Disk --> FS_DATA
```
