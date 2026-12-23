# runs/
# └── run-001/
#     ├── context.json
#     ├── workspace/
#     │   └── artifacts/
#     │       ├── extract/
#     │       ├── parse/
#     │       └── load/
#     └── logs/

import json
import os
import tempfile
from dataclasses import asdict, dataclass, field
from datetime import datetime
from enum import Enum, StrEnum
from pathlib import Path
from typing import Any

CONTEXT_JSON_FILENAME = "context.json"


class ExecutionStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"


@dataclass
class ArtifactRef:
    uri: str
    format: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class TaskResult:
    values: dict[str, Any] = field(default_factory=dict)
    outputs: dict[str, ArtifactRef] = field(default_factory=dict)  # artifacts
    runtime: dict[str, Any] = field(default_factory=dict)  # temp objects


@dataclass
class StepState:
    status: ExecutionStatus = ExecutionStatus.PENDING
    retry_policy: dict[str, Any] = field(default_factory=dict)
    attempt: int = 0
    result: TaskResult | None = None
    function: str | None = None
    kwargs: dict[str, Any] = field(default_factory=dict)
    started_at: datetime | None = None
    completed_at: datetime | None = None
    error: str | None = None


@dataclass
class TaskState:
    status: ExecutionStatus = ExecutionStatus.PENDING
    steps: dict[str, StepState] = field(default_factory=dict)
    result: TaskResult | None = None
    runtime: dict[str, Any] = field(
        default_factory=dict,
        repr=False,
        compare=False,
    )


@dataclass
class ExecutionContext:
    run_id: str
    workflow_id: str
    schema_version: int = 1
    status: ExecutionStatus = ExecutionStatus.PENDING
    values: dict[str, Any] = field(default_factory=dict)
    tasks: dict[str, TaskState] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ExecutionContext":
        tasks = {}

        for task_id, task_data in data.get("tasks", {}).items():
            steps = {
                step_id: StepState(
                    status=ExecutionStatus(step.get("status", "pending")),
                    attempt=step.get("attempt", 0),
                    result=cls._parse_result(step.get("result")),
                )
                for step_id, step in task_data.get("steps", {}).items()
            }

            tasks[task_id] = TaskState(
                status=ExecutionStatus(task_data.get("status", "pending")),
                steps=steps,
                result=cls._parse_result(task_data.get("result")),
            )

        return cls(
            run_id=data["run_id"],
            workflow_id=data["workflow_id"],
            schema_version=data.get("schema_version", 1),
            status=ExecutionStatus(data.get("status", "pending")),
            values=data.get("values", {}),
            tasks=tasks,
        )

    @staticmethod
    def _parse_result(data: dict | None) -> TaskResult | None:
        if data is None:
            return None

        outputs = {
            name: ArtifactRef(**artifact) for name, artifact in data.get("outputs", {}).items()
        }

        return TaskResult(
            values=data.get("values", {}),
            outputs=outputs,
        )

    @classmethod
    def from_json(cls, path: str | Path) -> "ExecutionContext":
        with Path(path).open(encoding="utf-8") as file:
            return cls.from_dict(json.load(file))

    def to_json(self) -> str:
        return json.dumps(
            asdict(self),
            default=lambda obj: obj.value if isinstance(obj, Enum) else obj,
            indent=2,
        )

    def save_json(self, path: str | Path) -> None:
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)

        temp_path = None

        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=path.parent,
                prefix=f".{path.name}.",
                suffix=".tmp",
                delete=False,
            ) as file:
                temp_path = Path(file.name)
                file.write(self.to_json())
                file.flush()
                os.fsync(file.fileno())

            Path(temp_path).replace(path)
            temp_path = None

        finally:
            if temp_path is not None:
                temp_path.unlink(missing_ok=True)

    def update(self, data: dict[str, Any]) -> None:
        if "run_id" in data and data["run_id"] != self.run_id:
            raise ValueError("Cannot change run_id")

        if "workflow_id" in data and data["workflow_id"] != self.workflow_id:
            raise ValueError("Cannot change workflow_id")

        if "status" in data:
            self.status = ExecutionStatus(data["status"])

        if "values" in data:
            self.values.update(data["values"])

        if "tasks" in data:
            for task_id, task_data in data["tasks"].items():
                if task_id not in self.tasks:
                    self.tasks[task_id] = TaskState()

                self._update_task_state(self.tasks[task_id], task_data)

    def _update_task_state(
        self,
        state: TaskState,
        data: dict[str, Any],
    ) -> None:
        if "status" in data:
            state.status = ExecutionStatus(data["status"])

        if "result" in data:
            state.result = self._parse_result(data["result"])

        if "steps" in data:
            for step_id, step_data in data["steps"].items():
                if step_id not in state.steps:
                    state.steps[step_id] = StepState()

                step = state.steps[step_id]

                if "status" in step_data:
                    step.status = ExecutionStatus(step_data["status"])

                if "attempt" in step_data:
                    step.attempt = step_data["attempt"]

                if "result" in step_data:
                    step.result = self._parse_result(step_data["result"])

    def get_task(self, task_id: str) -> TaskState:
        return self.tasks.setdefault(task_id, TaskState())
