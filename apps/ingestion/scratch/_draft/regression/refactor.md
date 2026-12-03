Recommended Workflow Summary

```md
1. Baseline Run ("run_20261007_001")
   ├── Extract Data -> saved in /vaults/.../run_20261007_001/extract
   └── Manifest -> status: SUCCESS

2. Trigger Regression Run ("reg_20261007_001")
   ├── Config Overrides:
   │     baseline_run_id: "run_20261007_001"
   │     start_step: "transform"
   ├── Initial Manifest: current_step_id = "transform"
   └── Transform Step: Reads source data directly from /vaults/.../run_20261007_001/extract
```

1. Distinct run_id Format (reg_<timestamp>_001, reg_<timestamp>_002)
    - Verdict: Excellent choice.
    - Why it works: Unique prefixing (reg_...) makes regression runs visually distinct in logs and workspace directories while maintaining strict timeline ordering.
    - Refinement: Ensure your TaskIdentity parsing logic in Task.from_path handles variable run_id patterns smoothly. Since run_id is derived from folder.name, Task.from_path won't care what string format the run_id uses—it will parse reg_<timestamp>_001 automatically without any code changes.
1. Direct Reference to Base Workspace (No Symlinks)
   - Verdict: Very clean and eliminates filesystem overhead.
   - Why it works: Avoiding symlinks removes file-system pollution, OS-level permission edge cases, and dangling symlink risks if the baseline run is eventually purged.
   - How to structure it cleanly: Rather than steps reaching into arbitrary filesystem paths, resolve the baseline path explicitly via TaskWorkspace or TaskContext. For example, when resolving step input paths:

        ```Python
        # Dynamic input resolution in TaskContext or StepContext
        baseline_workspace = TaskWorkspace(
            job_id=task.job_id,
            dataset_id=task.dataset_id,
            partition_date=task.partition_date,
            run_id=task.context.overrides["baseline_run_id"],
            exec_ctx=task.exec_ctx,
        )
        input_data_path = baseline_workspace.get_data_path("extract")
        ```

1. Omitting the Skipped Step from the Manifest
   - Verdict: Good, but needs one safeguard depending on how your orchestrator validates DAG dependencies.
   - The Consideration: If your orchestrator checks whether extract was completed before allowing transform to run, simply omitting extract from completed_steps in manifest.json might cause the orchestrator to fail a dependency check or attempt to run extract first.
   - Better Alternatives Depending on DAG Logic:
     - Option A (If pipeline execution starts at target_step_id):
Initialize the regression task with target_step_id="transform" (or set current_step_id="transform" in the initial manifest). The task simply starts execution at transform, bypassing extract entirely without touching manifest step history.
     - Option B (Explicit SKIPPED Status):
Record the step in the manifest, but with status ExecutionStatus.SKIPPED. This preserves accurate execution history in manifest.json ("we didn't forget extract; we intentionally skipped it for this regression run").
