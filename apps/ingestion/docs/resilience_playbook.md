# Resilience Playbook: Operational Recovery & Incident Response

This document defines how the Ingestion Engine handles infrastructure failures, silent process deaths, and temporal boundaries. It serves as a guide for SREs and developers to understand the automated self-healing mechanisms and manual intervention points.

---

## Failure Philosophy

1. **Infrastructure vs. Data**: We distinguish between transient infrastructure outages (`BLOCKED`) and deterministic data validation errors (`FAILED`).
2. **Zero-Touch Recovery**: Wherever possible, the engine self-heals without human intervention via zombie reclamation and circuit-breaker probing.
3. **Forensic Integrity**: Terminal failures (`FAILED/`) preserve all artifacts (manifests, input logs, error traces) for post-mortem analysis.
4. **Temporal Boundaries**: A "Midnight Kill" policy ensures retrying tasks do not cross past 23:59:59 UTC, preventing backlog starvation of next-day runs.

---

## Detailed State Scenarios

### 1. Zombie Tasks (Silent Process Death)
- **Scenario**: A Ray worker process is terminated (`SIGKILL`, node OOM, or spot preemption) without updating the manifest.
- **Detection**: `TaskManager.recover_zombie_tasks()` compares `StateHub` (`RUNNING`) against Ray's active cluster handles. If the handle is gone and heartbeat has drifted $> 5$ minutes, the task is marked a Zombie.
- **Action**: The task is reset to `PENDING` and re-queued automatically.

### 2. Service Outages (Shared Circuit Breaker)
- **Scenario**: An external analytical sink (ClickHouse, Snowflake) or source database becomes unreachable.
- **Detection**: The worker catches a transient connection error and increments the failure counter in `ServiceMonitor`.
- **Action**: Once 3 consecutive failures occur, the circuit breaker in `Diskcache` trips to `OPEN`. Affected tasks transition to `BLOCKED`.
- **Resolution**:
  - *Trigger Mode*: Waits through an in-run grace period. If unrecovered, terminates with exit code `75` (`EX_TEMPFAIL`) so external schedulers (Airflow/K8s) can retry cleanly.
  - *Daemon Mode*: Probes periodically; auto-resumes all blocked tasks once connectivity is restored.

### 3. Task Retries (Exponential Backoff)
- **Scenario**: A transient network blip or lock contention interrupts a step.
- **Action**: Task enters `RETRY` state with exponential backoff ($2^n \times 30\text{s}$, capped at 10 minutes).
- **Midnight Kill**: If the next calculated retry falls after 23:59:59 UTC, the task transitions immediately to `FAILED`.

---

## Incident Response Workflow

### Stage 1: Triage
Check global connectivity and circuit-breaker states:

```bash
uv run python -m apps.ingestion.src.main doctor
```

### Stage 2: Forensic Analysis
Inspect the terminal manifest and quarantined data:

```bash
# View error message and full traceback
cat .workspace/FAILED/{identity}/{run_id}/manifest.json

# Inspect raw quarantined records in JSONL format
head -n 20 .workspace/active/{identity}/{run_id}/extract/quarantine.jsonl
```

### Stage 3: Surgical Manual Recovery
When an underlying issue (e.g., bad credentials or network route) has been resolved:

```bash
# Resume execution from the exact point of failure
uv run python -m apps.ingestion.src.main run resume {run_id}

# Force a rewind to a specific activity
uv run python -m apps.ingestion.src.main run resume {run_id} --from extract
```
