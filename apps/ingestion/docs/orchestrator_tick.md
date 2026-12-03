# Orchestrator Tick & In-Memory Reconciliation

The Orchestrator operates a non-blocking reconciliation loop ("The Tick"). Instead of polling zero-byte files on disk (the deprecated filesystem EventBus), the engine directly polls in-flight Ray worker handles using `ray.wait()`.

```mermaid
graph TD
    Tick["Orchestrator Tick (reconcile_tasks)"] --> Poll["TaskManager: Non-blocking ray.wait()"]

    Poll -->|Completed TaskRef| Result["Fetch TaskResult (ray.get)"]
    Result -->|Success| Clean["Janitor: Mark Step Complete & Cleanup Workspace"]
    Result -->|Failure| Quarantine["Janitor: Quarantine Task to FAILED/"]
    Result -->|Service Outage| Block["Mark BLOCKED & Trip ServiceMonitor"]

    Tick --> Dispatch["TaskManager: Check Admission & Vitals"]
    Dispatch -->|Resources Available| Ray["Spawn Ray Worker Actor"]
    Dispatch -->|Saturated (CPU/MEM)| Wait["Queue Task in WAITING"]
```

### Key Differences from Deprecated Architecture
- **No Disk Polling**: Zero-byte marker files (`.done`, `.fail`, `.sync`) in `signals/` are completely removed.
- **Direct Handshake**: Results and exception traces pass directly from the Ray worker's return value to `TaskManager.process_completed_steps()`.
- **Atomic Manifest Updates**: State is written atomically to `manifest.json` on disk and committed to `ClickHouse` without intermediate signal file transitions.
