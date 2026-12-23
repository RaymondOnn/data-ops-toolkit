import argparse
from pathlib import Path

from ingest.context import ExecutionContext, ExecutionStatus
from ingest.execution import TaskExecution
from ingest.tasks import TASK_ORDER, TASK_REGISTRY
from pyspark.sql import SparkSession


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Execute a data ingestion job.")

    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--context", type=Path, required=True)
    parser.add_argument("--run-id")

    return parser.parse_args(argv)


def run_workflow(
    spark: SparkSession,
    context_path: Path,
    task_order: list[str] = TASK_ORDER,
    runtime_state: dict | None = None,
):
    context = ExecutionContext.from_json(context_path)
    runtime_state = runtime_state or {}

    for task_id in task_order:
        task_state = context.get_task(task_id)

        if task_state.status == ExecutionStatus.SUCCESS:
            continue

        execution = TaskExecution(
            spark=spark,
            context=context,
            task_id=task_id,
            step_id="",
            context_path=context_path,
            runtime_state=runtime_state,
        )

        task_state.status = ExecutionStatus.RUNNING
        context.save_json(context_path)

        try:
            task_fn = TASK_REGISTRY.get(execution.task_id)
            if task_fn is None:
                raise ValueError(f"Unknown task: {execution.task_id}")

            task_fn(execution)

            task_state = context.get_task(task_id)
            task_state.status = ExecutionStatus.SUCCESS
            context.save_json(context_path)

        except Exception:
            task_state = context.get_task(task_id)
            task_state.status = ExecutionStatus.FAILED
            context.save_json(context_path)
            raise


def main():
    args = parse_args()

    spark = SparkSession.builder.getOrCreate()
    run_workflow(spark=spark, context_path=args.context)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("K")
