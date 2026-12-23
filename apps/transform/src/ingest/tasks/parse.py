from pathlib import Path
from typing import Any

from ingest.context import TaskResult
from ingest.execution import TaskExecution


def parse(execution: TaskExecution):
    context = execution.context

    @execution.step(step_id="save_schema")
    def snapshot_schema(
        runtime_state: dict[str, Any],
        snapshot_dir: Path,
    ) -> TaskResult:
        df = runtime_state.get("extracted_df")

        if df is None:
            raise RuntimeError("Extracted DataFrame not found.")

        schema_json = df.schema.json()

        snapshot_path = snapshot_dir / f"{context.run_id}_schema.json"
        snapshot_path.parent.mkdir(parents=True, exist_ok=True)
        snapshot_path.write_text(schema_json, encoding="utf-8")

        return TaskResult(
            values={
                "schema_snapshot": {
                    "path": str(snapshot_path),
                    "schema": schema_json,
                }
            }
        )

    @execution.step(step_id="custom_parse")
    def custom_function():
        from ingest.execution import execute_step_function

        task_ctx = context.get_task(execution.task_id)
        step_config = task_ctx.steps[execution.step_id]

        return execute_step_function(
            context=context,
            step_id=execution.step_id,
            step_config=step_config,
            # builtins=BUILTIN_STEPS,
        )
