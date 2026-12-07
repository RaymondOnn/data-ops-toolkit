
# Ingestion Framework

A config-driven ETL framework that moves data in chunked, checkpointed steps, built on Ray for distributed execution and Polars for lazy streaming transforms. Datasets compose an explicit sequence of activities (extract → transform → write → publish); the activity contracts are fixed, the pipeline order is not.

It exists to solve a specific operational problem: pipelines that are fast to build but painful to run — where a mid-pipeline failure means reprocessing everything, and where you can't tell whether a run is progressing, stuck, or dead. The design centers on per-chunk state, per-chunk recovery, and enough instrumentation to answer "what is happening right now?" without attaching a debugger.

## Design goals

Three objectives drove the architecture. Each has a decision record in `DESIGN.md`:

- **State persistence** — a per-partition run manifest, a hot cache for scheduling, and filesystem signal files, so a partition can resume from failure rather than restart.
- **Self-healing recovery** — the system detects and repairs its own failures: zombie re-queue, circuit breaker on service outage, retry with backoff, janitor expiry, and per-hook failure policy. Operator-initiated `resume` is the manual fallback for cases automation can't fix.
- **Observability** — five observation surfaces (below) plus a `doctor` diagnostic suite, so an operator can see what a run is doing without reading code. The alternative is a print statement and an hour-long re-run per question.

```text
                        CONFIG (YAML)
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│ ORCHESTRATOR / RUNTIME                                          │
│ - Pre-flight Admission Check (RAM/CPU/Circuit Breakers)         │
│ - Deterministic Vault Creation (.workspace/active/)             │
│ - Per-partition run identity + manifest                         │
└───────────────────────────────┬─────────────────────────────────┘
                                │
                                ▼
┌───────────────────────────────────────────────────────────────────┐
│                       DISTRIBUTED RAY WORKERS                     │
│                                                                   │
│ [ EXTRACT ] ──(Clean / Quarantine Stream)                         │
│     │                                                             │
│     ├───► Clean Chunks ──► Parquet Vault (part_0000.parquet)      │
│     └───► Bad Rows ──► QuarantineHandler (JSON raw_data)          │
│                                                                   │
│ [ TRANSFORM ] ──(Polars LazyFrame Streaming)                      │
│     │                                                             │
│ [ WRITE ] ──► Staging Tables (DB_STG_YYYYMMDD)                    │
│     │                                                             │
│ [ PUBLISH ] ──► Atomic Target Swap / Merge                        │
│                                                                   │
│ ┌─────────────────────────────────────────────────────────────┐   │
│ │ HOOKS — pre / post on any call or step, per dataset         │   │
│ │ copy · delete · notify on_failure: abort|warn|skip          │   │
│ │ e.g. extract.post → copy raw file to S3 archive vault       │   │
│ └─────────────────────────────────────────────────────────────┘   │
└────────────────────────────────┬──────────────────────────────────┘
                                 │
                                 ▼
┌─────────────────────────────────────────────────────────────────┐
│ TELEMETRY & IN-MEMORY RECONCILIATION                            │
│ - Non-Blocking Ray Task Polling (ray.wait)                      │
│ - Forensic Audit Logs (ClickHouse META.EXECUTION_LOG)           │
└─────────────────────────────────────────────────────────────────┘
```

**Steps are declarative; hooks are imperative.**
A dataset's `config.yaml` lists stees and the data dependencies between them, each output referenced by name (`{steps.<id>.<field>}`). Any call may additionally declare `hooks.pre` / `hooks.post`: actions with their own target, timeout, and failure policy (`on_failure: abort | warn | skip`).

Hooks exist for side effects that don't fit the activity contract — copying a source file to an archive bucket, cleaning up intermediates, notifying on completion — without forcing every dataset to carry a activity it doesn't need. Execution can be scoped with `--from` / `--to`.

| Layer | Tech | Why |
| --- | --- | --- |
| Compute | Ray | Process isolation and horizontal scaling without the GIL |
| Data engine | Polars | Rust-level performance with LazyFrame streaming |
| Resilience | Diskcache | Low-latency, atomic state sharing across Ray workers |
| Serialization | msgspec | Low-overhead manifest and config marshalling |
| Telemetry | ClickHouse | High-throughput store for historical run metrics |
| CLI | Typer | Type-safe, self-documenting commands |

## Quickstart

Requires Python 3.11+ (managed with `uv`), Ray (local is fine), and ClickHouse for telemetry.

Verify the environment:

``` sh
uv run python -m ingestion doctor
```

Run a dataset end-to-end:

```sh
python -m ingestion run 2024-05-20 --job-id test-job --dataset orders
```

Run only extract and transform:

```sh
python -m ingestion run 2024-05-20 --job-id test-job --dataset orders --from extract --to transform
```

## Objectives and implementation

| Objective | Implemented | Status | Detail |
| --- | --- | --- | --- |
| State persistence | Per-run manifest (`.workspace/active/{identity}/{run_id}/manifest.json`); Diskcache hot cache for scheduling decisions; ClickHouse audit log | Done | `DESIGN.md` §State persistence |
| Recovery | Per-chunk retry (exponential backoff 2^n×30s, 10-min cap); quarantine for bad rows; zombie re-queue on heartbeat drift; circuit breaker on service outage; `resume {run_id}` and `resume --from` | Done | `DESIGN.md` §Recovery |
| Observability | Ray dashboard; ClickHouse `META.EXECUTION_LOG`; structured `.jsonl` logs; live manifest progress; | Partial — no metrics export, alerting, or dashboards yet | `DESIGN.md` §Observability; `ROADMAP.md` |

| Objective | Implemented | Status | Detail |
| --- | --- | --- | --- |
| State persistence | Per-partition run manifest (`.workspace/active/{identity}/{run_id}/manifest.json`); Diskcache hot cache for scheduling decisions; filesystem signal files (`.done`/`.fail`/`.blocked`/`.cmd`); ClickHouse audit log | Done | `DESIGN.md` §State persistence |
| Recovery (self-healing) | Zombie re-queue on heartbeat drift; circuit breaker after 3 service failures; retry with exponential backoff (2^n×30s, 10-min cap); janitor purge of expired tasks; per-hook failure policy (`abort`/`warn`/`skip`). Manual fallback: `resume {run_id}` / `resume --from` | Done | `DESIGN.md` §Self-healing; table below |
| Observability | Ray dashboard; ClickHouse `META.EXECUTION_LOG`; structured `.jsonl` logs; live manifest progress;  | Partial — no metrics export, alerting, or dashboards; hooks appear in the manifest as call-scoped children but are not yet in the surface table | `DESIGN.md` §Observability; `ROADMAP.md` |

## Monitoring and diagnostics

| Surface | How |
| --- | --- |
| Manifest | `.workspace/active/{identity}/{run_id}/manifest.json` — live activity progress |
| Ray dashboard | `http://localhost:8265` — worker resource utilization |
| Metadata Database | `SELECT * FROM META.EXECUTION_LOG` — historical run metrics |
| Structured logs | `.workspace/logs/{job_id}.jsonl` |

`doctor` for pre-flight and live diagnosis:

## Recovering a failed run

1. Inspect the manifest: `python -m ingestion test peek .workspace/FAILED/{run_id}/manifest.json`
2. Check connectivity: `python -m ingestion doctor connect {service}`
3. Inspect data at the failure point: `python -m ingestion test peek .workspace/FAILED/{run_id}/extract/ --sql "SELECT count(*) FROM self"`
4. Resume from the failure point: `python -m ingestion resume {run_id}` (or `--from extract` to rewind)

## Self-healing

| Failure mode | Detection | Automated action |
| --- | --- | --- |
| Zombie tasks | `MaintenancePolicy` compares RUNNING cache against Ray GCS | Re-queued after >5 min heartbeat drift |
| Service outage | `ServiceMonitor` trips circuit breaker after 3 failures | Tasks moved to `HOLD/`; daemon auto-resumes on recovery |
| Transient errors | Executor catches retriable exceptions | Exponential backoff; midnight-kill cap |
| Task expiry | `ExpiredState` checks threshold in DB | Janitor purge; extract-complete tasks protected |

## Common commands

| Command | Purpose |
| --- | --- |
| `python -m ingestion start` | Always-on daemon, schedule-driven |
| `python -m ingestion run <date> --job-id <j> --dataset <d>` | Run to completion |
| `python -m ingestion add <date> ...` | Queue an ad-hoc run for the daemon |
| `python -m ingestion resume {run_id}` | Resume a failed run |
| `python -m ingestion stop [--force]` | Drain or kill the daemon |
| `python -m ingestion clean [--days N]` | Purge expired tasks |

Global flags: `--dry-run`, `--verbose/-v`, `--ray_mode local|cluster`.

## Running tests

Run the full test suite:

```bash
uv run pytest
```

Run specific test tiers:

```bash
# Unit tests
uv run pytest apps/ingestion/tests/unit/

# Integration and resilience lifecycle tests
uv run pytest apps/ingestion/tests/integration/

# Property-based Hypothesis tests
uv run pytest -k "test_dates or test_dict or test_common"
```

Tests run against local Ray processes and containerized ClickHouse/Floci rather than multi-node clusters or live cloud APIs.

## Repository layout

[ASSUMPTION — adjust to the real tree]

- `apps/ingestion/` — CLI, orchestrator, stages, state
- `config/jobs/` — per-dataset job configs
- `docs/` — architecture decision records, component graphs, resilience playbook
- `.workspace/` — runtime state: manifests, signals, data vault, logs

## Further reading

| Doc | Description |
| --- | --- |
| `DESIGN.md` | Decision records (activity-vs-batch, state, recovery, observability, extensibility) |
| `docs/task_lifecycle.md` | Provisioning → execution → telemetry deep dive |
| `docs/resilience_playbook.md` | Incident response and self-healing configuration |
| `docs/configuration_guide.md` | Job YAML schema and validation rules |
