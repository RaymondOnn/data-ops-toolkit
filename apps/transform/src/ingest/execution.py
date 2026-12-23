import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from functools import wraps
from pathlib import Path
from typing import Any, ParamSpec, TypeVar

from pyspark.sql import SparkSession

from .context import ExecutionContext, ExecutionStatus, StepState, TaskResult


@dataclass
class RetryPolicy:
    max_attempts: int = 1  # max_attempts=1 means no retry.
    delay_seconds: float = 5
    backoff: float = 2

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "RetryPolicy":
        return cls(
            max_attempts=data.get("max_attempts", 1),
            delay_seconds=data.get("delay_seconds", 5),
            backoff=data.get("backoff", 2),
        )


_CUSTOM_FUNCTIONS: dict[str, Callable] = {}


def register_function(name: str):
    def decorator(func: Callable):
        if name in _CUSTOM_FUNCTIONS:
            raise ValueError(f"Function already registered: {name}")

        _CUSTOM_FUNCTIONS[name] = func
        return func

    return decorator


def execute_step_function(
    context: ExecutionContext,
    step_id: str,
    step_config: StepState,
    # builtins: dict[str, Callable],
) -> Any:
    function_path = step_config.function

    if function_path:
        import importlib

        try:
            module_path, function_name = function_path.rsplit(".", 1)
            module = importlib.import_module(module_path)
            func = getattr(module, function_name)
        except (ImportError, AttributeError, ValueError) as exc:
            raise ValueError(f"Cannot resolve custom function: {function_path}") from exc

    # else:
    #     func = builtins.get(step_id)

    #     if func is None:
    #         raise ValueError(f"Unknown built-in step: {step_id}")

    if not callable(func):
        raise TypeError(f"Step function is not callable: {function_path}")

    return func(context, **step_config.kwargs)


P = ParamSpec("P")
R = TypeVar("R")


@dataclass
class TaskExecution:
    context: ExecutionContext
    spark: SparkSession
    task_id: str
    context_path: Path
    runtime_state: dict[str, Any]
    step_id: str

    def step(
        self, step_id: str, **options: Any
    ) -> Callable[[Callable[P, R | TaskResult | None]], Callable[P, TaskResult]]:
        self.step_id = step_id

        return run_step(
            execution=self,
            step_id=step_id,
            **options,
        )


# Utility functions return native Python results.
# Workflow step functions return TaskResult.
# run_step() only accepts workflow step functions.


def run_step(
    execution: TaskExecution,
    step_id: str,
    *,
    runtime_outputs: tuple[str, ...] = (),
    value_key: str = "result",
    retry_on: tuple[type[Exception], ...] = (Exception,),
) -> Callable[
    [Callable[P, R | TaskResult | None]],
    Callable[P, TaskResult],
]:
    def decorator(
        func: Callable[P, R | TaskResult | None],
    ) -> Callable[P, TaskResult]:
        @wraps(func)
        def wrapper(
            *args: P.args,
            **kwargs: P.kwargs,
        ) -> TaskResult:
            context = execution.context
            context_path = execution.context_path
            runtime_state = execution.runtime_state
            task_id = execution.task_id

            task_ctx = context.get_task(task_id)
            step_state = task_ctx.steps.setdefault(step_id, StepState())

            policy = RetryPolicy.from_dict(step_state.retry_policy or {})

            step_state.function = f"{func.__module__}.{func.__qualname__}"

            # Check whether a completed step can be skipped.
            runtime_available = all(key in runtime_state for key in runtime_outputs)

            if step_state.status == ExecutionStatus.SUCCESS and runtime_available:
                return step_state.result or TaskResult()

            delay = policy.delay_seconds
            attempts_this_run = 0

            while attempts_this_run < policy.max_attempts:
                attempts_this_run += 1
                step_state.attempt += 1
                step_state.status = ExecutionStatus.RUNNING
                step_state.started_at = datetime.now()
                step_state.error = None

                context.save_json(context_path)

                previous_step_id = execution.step_id
                execution.step_id = step_id

                try:
                    raw_result = func(*args, **kwargs)

                    if isinstance(raw_result, TaskResult):
                        result = raw_result
                    elif raw_result is None:
                        result = TaskResult()
                    else:
                        result = TaskResult(values={value_key: raw_result})

                    runtime_state.update(result.runtime)

                    missing_outputs = [key for key in runtime_outputs if key not in runtime_state]

                    if missing_outputs:
                        raise RuntimeError(
                            f"Step '{step_id}' did not produce "
                            f"required runtime outputs: {missing_outputs}"
                        )

                    step_state.result = TaskResult(
                        values=result.values,
                        outputs=result.outputs,
                    )
                    step_state.status = ExecutionStatus.SUCCESS
                    step_state.completed_at = datetime.now()
                    step_state.error = None

                    context.save_json(context_path)

                    return result

                except Exception as exc:
                    step_state.status = ExecutionStatus.FAILED
                    step_state.error = f"{type(exc).__name__}: {exc}"
                    context.save_json(context_path)

                    if not isinstance(exc, retry_on) or attempts_this_run >= policy.max_attempts:
                        raise

                    time.sleep(delay)
                    delay *= policy.backoff

                finally:
                    execution.step_id = previous_step_id

            raise RuntimeError(f"Step '{step_id}' failed after {attempts_this_run} attempts.")

        return wrapper

    return decorator
