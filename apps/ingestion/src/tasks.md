incorporate data retention policies i.e. can keep data for 1 year
error_handling / exception hook / separate task and app exceptions
[x] disable self-healing
feature flags
work on CD process.

- Can't proceed to K8S without this
- regression testing
bug: check updates
qn: change fallback in TaskCache to build from manifest
idea: saving to filesystem -> data lakes
idea: bash pipe input and output
idea: new stages: download, iterate, parse for ai pipeline
idea: two extract steps -> merge the two datasets
idea: dry run mode
idea: run budgets i.e max_run_events, max_run_duration
idea: add cdc ingestion

idea: add lakehouse client i.e. iceberg, delta
idea: add api clients
qn: rerun the entire stage or saving progress. especially for api pagination
idea: config via sql (dbt-style)
idea: late-arriving data: allow reingesting partition dates a few days
add partition field for config to address looping over partitions
include terraform format

- database mode: truncate / incremental (update_key) / snapshot / cdc
zomie recovery
check if hooks can trigger other hooks on failure.
meta_repo: schema evo missing schema info
file glob using YYYY, MM, DD
api clients
quarantine: just bad column or whole row, capture exception

----------
add is_backfill
timeout monitor: timeout vs duration threshold
transform_config for python func
terraform for local env
split taskworkspace
test suite

quarantine ledger
refactor Tryaginlater
refactor ServiceMonitor
Migration to Trigger only
Rework CLI entrypoint, link backill flag
Re-design the custom transform function process
Dry-run mode - for mass generate dependency graphs
Regression Testing
Schema Management Object
upon init, task queue declare persisted jobs in queue. Option to clear
runvars to include source metadata.

ingestr / filament, <https://github.com/galaxy-io/filament>

### Planned Enhancements & s

- [ ] **Status Integrity**: Add automated validation in `TaskMetadata` ensuring the status in the key matches the serialized object state.
- [ ] **Queue Monitoring**: Implement 'queue age' tracking to issue `WARNING` logs for tasks stuck in `PENDING` for > 30 minutes.
- [ ] **Priority Eviction**: Design priority-based eviction to reclaim resources (e.g., stopping an IO worker for a high-priority TRANSFORM task).
- [ ] **PEX Integrity**: Implement `app doctor pex` to verify MD5 checksums against the S3 master code.
- [ ] **Recovery Simulation**: Implement a 'dry-run' for the recovery command to preview resume stages without moving data.

### Resilience & Limit Testing (Roadmap)

- [ ] **Chaos Monkey**: Implement a utility to randomly `ray.cancel()` active tasks to verify Zombie recovery.
- [ ] **Connectivity Interruption**: Simulate database "flapping" to verify that Circuit Breakers correctly move tasks to `BLOCKED`.
- [ ] **Memory Pressure**: Run a 100M row ingestion with a 2GB container limit to verify Polars LazyFrame streaming.
- [ ] **Backpressure Validation**: Queue 500 tasks simultaneously to verify the `Compute` logical capping and system-level CPU/MEM throttling.
- [ ] **Disk Full Scenario**: Physically fill the workspace partition to verify the `DISK_THRESHOLD_HALT` logic.

### K8S Deployment Readiness (Revisit during actual deployment)

- [ ] **Cgroup Memory Reconciliation**: Refine `check_k8s_vitals` to verify `Compute` uses pod limits instead of node memory.
- [ ] **Storage Latency Benchmarking**: Tune `check_storage_performance` thresholds based on chosen cloud storage (EFS vs EBS).
- [ ] **Downward API Integration**: Verify Pod Name/Namespace env vars are correctly mapped in Helm charts.
- [ ] **Ray-on-K8S Lifecycle**: Validate `ray.shutdown()` behavior during Pod pre-stop hooks.

1. Artifact Verification (The "MD5 Handshake")
Currently, you upload to S3 and then pull to the server. If a network hiccup occurs during the upload, you might end up with a corrupted PEX on your server.

The Improvement: Generate an MD5 checksum of the PEX on your Mac runner and save it as an S3 object (e.g., app.pex.md5).

Why: After the App Server pulls the PEX, it should run md5sum -c app.pex.md5. If they don't match, the deployment should abort immediately before switching the symlink. This prevents running "broken" binaries.

1. The "Pre-Switch" Validation (Dry Run)
Your health check currently happens after the symlink is switched. If the new version is broken, the symlink is already pointing to it.

The Improvement: Run the health check on the new folder before running the ln -sfn command.

Bash

# Inside the deployment script

/opt/deploy/ingestion/$RELEASE_ID/app.pex --version || exit 1

# ONLY IF ABOVE PASSES, then switch the link

ln -sfn /opt/deploy/ingestion/$RELEASE_ID/app.pex /opt/deploy/current_app.pex
Why: This turns your deployment into a "Blue-Green" style switch at the directory level, ensuring the "Current" pointer only ever points to something that can actually boot up.

1. Multi-Container Deployment (Parallelism)
Your current script handles one app server. If you have both a DEV and a PROD container running:

The Improvement: Use the GitHub environment feature to map the SSH ports dynamically.

YAML

# Example snippet

host: ${{ secrets.SSH_HOST }}
port: ${{ github.event.inputs.environment == 'prod' && 2223 || 2222 }}
Why: This allows the same workflow to target different containers based on your input, proving you can manage multi-stage environments from a single pipeline.

1. Core Orchestrator Features & State Management
Data Retention Policies: Incorporate explicit data retention policies (e.g., for archived data, intermediate data) to manage storage lifecycle.
Self-Healing Control: Implement mechanisms to selectively disable or configure self-healing behaviors.
Masking Types: Add functionality for data masking (e.g., PII masking).
Enhanced Error Handling: Implement more robust error handling and exception hooks across the pipeline.
Dry Run Mode: Fully integrate and refine the dry run capabilities across all stages.

2. Resilience & Limit Testing (Chaos Engineering)
The test CLI app is currently commented out in apps/ingestion/**main**.py, so the first step is to enable it. Once enabled, the following roadmap items are pending:

Enable test CLI: Uncomment app.add_typer(test_app, name="test") in apps/ingestion/**main**.py.
Chaos Monkey: Implement a utility to randomly ray.cancel() active tasks to verify Zombie recovery.
Connectivity Interruption: Simulate database "flapping" to verify that Circuit Breakers correctly move tasks to BLOCKED.
Memory Pressure Testing: Run a 100M row ingestion with a 2GB container limit to verify Polars LazyFrame streaming and memory safety.
Backpressure Validation: Queue 500 tasks simultaneously to verify the Compute logical capping and system-level CPU/MEM throttling.
Disk Full Scenario: Physically fill the workspace partition to verify the DISK_THRESHOLD_HALT logic.
3. Deployment & CI/CD Readiness
These items are crucial for robust deployment and continuous integration.

Artifact Verification (MD5 Handshake):
Generate an MD5 checksum of the PEX on the build runner.
Save this checksum as an S3 object (e.g., app.pex.md5).
After pulling the PEX, verify its integrity using md5sum -c app.pex.md5 before deployment.
Pre-Switch Validation:
Run health checks on the new deployment folder before switching the symlink (ln -sfn).
Only switch the symlink if the health check passes.
S3 Cleanup Strategy:
Add a Lifecycle Policy to the LocalStack S3 bucket (or a step in cd.yaml) to delete old PEX versions.
PEX Layering Strategy:
Implement logic to only build and upload deps.pex if pyproject.toml or requirements.txt has changed.
Multi-Container Deployment:
Use GitHub environment features to dynamically map SSH ports for targeting different containers (e.g., DEV vs. PROD).
K8S Deployment Readiness (Revisit during actual deployment):
Refine check_k8s_vitals to verify Compute uses pod limits instead of node memory.
Tune check_storage_performance thresholds based on chosen cloud storage (EFS vs EBS).
Verify Pod Name/Namespace environment variables are correctly mapped via Downward API integration in Helm charts.
Validate ray.shutdown() behavior during Pod pre-stop hooks.
4. Data Handling & Quality
Schema Merging Type Conflicts: In ExtractStage._merge_schemas, add logic to handle type conflicts (e.g., Float vs Int) when merging schemas from multiple files.
CSV Row Count Optimization: For StorageSource.get_work_units, if dealing with thousands of small CSV files, optimize the row count check to avoid full file scans.
File-based is_equal Robustness: Enhance StorageSink.is_equal to perform deeper data comparison for non-Parquet files, beyond just metadata.
Quarantine & Repair Logic (from libs/file/file.py - currently commented out):
Re-integrate and activate the repair_json, repair_xml, repair_csv functions (currently some repair logic exists in handlers, but the commented file suggests a more centralized approach).
Implement fetch_by_hash for Content Addressable Storage (CAS) archive retrieval.
Implement quarantine functionality to move offending files and generate error reports.
Implement update_manifest to maintain a manifest.jsonl for archival.
Implement garbage_collect to purge orphaned files not registered in the manifest.
Implement rebuild_metadata_from_manifest to reconstruct metadata from the manifest.
5. Regression Testing Enhancements
Data Reuse: Implement a mechanism to reuse extracted data from a baseline job for test jobs when the ExtractStep has not changed.
Multi-Dataset Regression: Verify the regression testing framework fully supports scenarios involving one or more datasets.
Affected Dataset Discovery: Enhance the ability to figure out which datasets are affected by changes (the test impact command exists, but the requirements suggest further refinement).
Comparison without Primary Key: Explore hash-based bucketing or other strategies for data comparison when datasets lack a primary or natural join key.

You need to test the "handshakes" between the Orchestrator, the Disk, and the Ray Workers.

Here is how I recommend splitting the testing to cover all components and processes:

Tier 1: Atomic Component Testing (Logic & Rules)
These tests verify individual classes behave correctly without requiring Ray or a Database.

Context Builder: Verify hierarchical lookup (Dataset > Job > App) and ${VAR} expansion.
Format Handlers: Test ParquetHandler, CSVHandler, and JSONHandler with small edge-case files (BOMs, trailing commas, empty files).
Admission Policies: Test DenyDuplicateAdmission by mocking a cache and ensuring it blocks duplicate runs.
Path Formulas: Verify TaskWorkspace.get_data_path returns the exact deterministic hierarchy you designed.
Tier 2: Stateful Integration Testing (The "Workbench")
These tests verify that the TaskWorkspace and Task objects manage the filesystem correctly.

Lifecycle Markers: Provision a task, "check-in" to EXTRACT, and verify manifest.json reflects the change.
Surgical Cleanup: Execute create_symlink and reset_data_dir, then verify the symlinks are relative and portable.
Relocation: Mock a failure, call relocate("FAILED"), and verify the folder moves from active/ to FAILED/ while keeping its internal structure.
Tier 3: Workflow Orchestration Testing (The "Scenario" Suite)
This is where your ScenarioType in test.py comes into play. Instead of just manual CLI commands, these should be structured as automated tests.

Happy Path: A mock source to a mock sink. Verify the bitmask is all.
Recovery Workflow:
Trigger a job.
Simulate a failure at TRANSFORM (manually delete the folder or corrupt the manifest).
Run the recover_task_by_path logic.
Verify bits are unset and markers are purged.
Cleanup/TTL Workflow: Set a very short TTL (1 second), wait, run the Janitor sweep, and verify the data/ vault and active/ folders are gone.
Tier 4: Resilience & Chaos (Distributed Stress)
Zombie Detection: Start a task, kill the Ray worker process, run recover_zombie_tasks, and verify it re-queues.
Backpressure: Spoil the CPU usage and verify Compute._can_fit returns False, holding tasks in WAITING.

Phase 1: Safety Net & Repo Hygiene (Do First)

You can't keep PRs small safely if CI is broken or you're afraid of regressions. Doing folder/doc cleanup before refactors also prevents painful merge conflicts.

Fix CI Workflow (CICD) — Get lint, type-checking, and existing tests green on every PR.
Regression Testing (baseline) (New Work) — Start small: 1–2 end-to-end golden-path tests so refactors are safe.
Sustainable documentation strategy (Others) — Define lightweight rules (e.g., update AGENTS.md / ADRs only on boundary changes) so docs don't bloat every PR.
Optimize folder structure for LLM assistance (Others) — Make this a pure move/rename PR with zero logic changes.

Phase 2: Error, Monitoring & Queue Foundations
TryAgainLater, ServiceMonitor, TimeoutMonitor, and Alerts all depend on your exception and retry model. Doing these in order prevents rework.
5. [DONE] Improve error handling & custom exceptions (Refactors) — Establish the exception hierarchy first.
6. [DONE] Refactor TryAgainLater (Refactors) — Align with the new exception hierarchy.
7. [DONE] Refactor ServiceMonitor (Refactors) — Build on the cleaned-up retry/error types.
8. Rework TimeoutMonitor: timeout vs duration thresholds (Refactors) — Clean, isolated PR once monitor conventions are set.
9. Task queue: declare persisted jobs on init + clear option (Refactors) — Strong crash-recovery story for a portfolio review.

Phase 3: Data Contracts, Quarantine & Core Pipeline
Data quality and schema contracts are standout portfolio talking points for a data-ops project.
10. Schema Management Object (Refactors) — Foundation for quarantine and table formats.
11. More fully-featured quarantine class for files (Leftover polish) — Leverages the schema & error foundations.
12. Quarantine recovery process for quarantine rows (Leftover polish) — Replay/reprocess story built on #10–11.
13. Runvars to include source metadata (Leftover polish) — Small, self-contained PR.
14. Re-design custom transform function process (Refactors) — Isolated to the transform stage.
15. Partition-based configuration (Refactors) — Sets up clean backfill and trigger semantics.

Phase 4: CLI, Triggers & Operator UX (Best Demo Material)
Rework CLI entrypoint + add --backfill flag (Leftover polish) — Builds directly on partition-based config (#15).
Dry-run mode (mass generate dependency graphs) (New Work) — Great visual/CLI output to showcase in your README.
Migration to Trigger-only (New Work) — Cleaner once CLI, queue recovery, and dry-run are settled.
Alerts System (logs, email alerts) (New Work) — Plugs cleanly into your already-refactored exceptions, ServiceMonitor, and TimeoutMonitor.

Phase 5: Connectors & Full Deployment Pipeline (Last / Parallelizable)
These are independent extensions—keep them to 1 PR per client or workflow.
20. Finish up implementing API Clients (Leftover polish) — Split into 1 PR per client.
21. Add table format clients (New Work) — Split into 1 PR per format (Iceberg/Delta/etc.), using Schema Management (#10).
22. Finalize workflow for Rollback (CICD) — Easier to finalize once triggers and app behavior are stable.
23. Add test scripts for full deployment pipeline (CICD) — Ties CI, deploy, and rollback together end-to-end.

3 Rules to Keep Every PR Small
Separate structure from behavior: Never mix a file move (#4) or a refactor (#5–9) with a new feature.
Use a two-step split for big refactors: PR A introduces the new interface/class alongside the old one; PR B migrates callers and deletes the old code.
1 connector = 1 PR: Never bundle multiple API clients (#20) or table formats (#21) into one PR.
