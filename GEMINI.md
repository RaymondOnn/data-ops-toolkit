# GEMINI.md - Data-Ops Toolkit Engineering Standard

This document defines the architectural guardrails, coding standards, and monorepo constraints for the `data-ops-toolkit`. Gemini must strictly follow these rules when it generates code or suggests refactors.

## 1. Monorepo Architecture

### Structure

- **`apps/`**: Independent, deployable units (e.g., `ingestion`). Each app must have its own `src/` directory and entry points.
- **`libs/`**: Shared internal libraries (e.g., `libs/file`, `libs/utils`). Libraries must remain generic. They must not import from `apps/`.
- **Dependency Management**: Use `uv` for all package management.
  - Define workspace-wide dependencies in the root directory.
  - Use `pyproject.toml` for local definitions in Apps and Libs.
  - Always suggest `uv run ...` or `uv pip install ...` for environment actions.

### Cross-Package Imports

- Use absolute imports: `from libs.file.file import FileClient`.
- Avoid circular dependencies between libraries (`libs`).

## 2. Core Tech Stack

- **Python**: Version 3.11+. Strict type hinting is required.
- **Orchestration**: Ray for distributed task execution.
- **Data Handling**: Polars for high-performance DataFrames. Prefer `LazyFrame` for large datasets.
- **Storage I/O**: `fsspec` and `universal-pathlib` (`UPath`) for protocol-agnostic paths (S3, Local, Azure).
- **Database**: ClickHouse is the primary analytical sink.
- **CLI**: Typer for all command-line interfaces.

## 3. Architecture & Design Patterns

### Design Guardrails

- **Atomic Operations**: State transitions must be atomic (e.g., write a temporary file, then use `fs.mv` to copy it to the final path).
- **Content-Addressable Storage (CAS)**: Use the `CASArchiveMixin` for long-term archiving to verify deduplication via SHA-256 hashes.
- **Observer Pattern**: Prefer observers over hard-coded side effects in the core engine (e.g., `self.drive_engine` logic).
- **Guard Clauses**: Use early returns or early raises to reduce nesting.

### Design by Contract (DbC)

Define explicit, verifiable agreements at module, class, and function boundaries so callers and callees share clear assumptions.

#### 1. Contract Mechanisms

- **Static Contracts (Default):** Make illegal states unrepresentable using `NewType`, `@dataclass(frozen=True)`, consumer-owned `Protocol` classes, and exhaustive `match/case` state machines with `assert_never`.
- **Runtime Contracts (Boundaries Only):** Use `icontract` (`@require`, `@verify`, `@invariant`) or `__post_init__` validation at public module entry points, state transitions, and external I/O boundaries.
- **No Bare Asserts:** Never use bare `assert` statements for runtime contract enforcement because `python -O` strips them.

#### 2. Contract Categories

- **Preconditions (`@icontract.require`):** Validate boundary inputs before execution (e.g., non-empty `RunId`, required `pl.LazyFrame` schema columns, valid `UPath` schemes).
- **Postconditions (`@icontract.verify`):** Guarantee output properties (e.g., atomic target `UPath` exists, output `LazyFrame` contains expected columns).
- **Invariants (`__post_init__` / `@icontract.invariant`):** Enforce structural truths that must always hold (e.g., `clean_rows + quarantined_rows == total_rows`, `start_ts <= end_ts`, acyclic imports via `import-linter`).

#### 3. Selective Enforcement Rule

- Apply runtime contracts only at **outer edges**, **state transitions**, and **configuration/result structs**.
- Do not place runtime contract decorators inside hot inner loops or small private helpers; trust static types once data crosses the boundary.

#### 4. Testing Contracts

See §5.3 (Contract Verification & Testing) for contract fuzzing, violation tests, and symbolic checking standards.

## 4. Coding Standards & Python Best Practices

### Modern Python Styling

- Use **Structural Pattern Matching** (`match/case`) instead of complex `if/elif/else` chains when checking structural shapes or literal values.
- Use **Abstract Base Classes (ABCs)** and `Protocol` classes to define structural protocols and strict interfaces.
- Prefer **Data Classes** (`@dataclass(frozen=True)`) or Pydantic models for configuration and structured state containers instead of raw dictionaries.

### Strict Static Typing Standards

- **Zero `Any` Policy:** Never use `typing.Any`. Use `object` for unknown inputs that require runtime narrowing, or `TypeVar` / generics for polymorphic containers.
- **Type Narrowing Over `cast()`:** Avoid `typing.cast()` and `# type: ignore`. Use `isinstance()`, `match/case`, or custom `typing.TypeGuard` / `typing.TypeIs` functions to narrow types safely.
- **Semantic Primitives (`NewType`):** Prevent argument-swapping bugs on raw primitives by wrapping domain identifiers in `typing.NewType` (e.g., `RunId = NewType("RunId", str)`, `Sha256Hash = NewType("Sha256Hash", str)`).
- **Immutable Collections in Signatures:** Prefer read-only abstract types (`Sequence[T]`, `Mapping[K, V]`, `Iterable[T]`) over mutable concrete types (`list[T]`, `dict[K, V]`) in function parameters.
- **Type Checker Enforcement:** All code must pass strict static analysis (`mypy --strict` or `pyright` in strict mode) with zero errors before completion.

### Boundary vs. Internal Typing Strategy

- **External Boundaries (Parse, Don't Just Type-Hint):**
  - Static types do not exist at runtime. Never trust raw inputs from CLI arguments (Typer), external storage (`UPath` JSON/YAML/Parquet files), ClickHouse query results, or Ray serialized payloads.
  - Type raw boundary inputs as `object` or `Mapping[str, object]`, then immediately validate and parse them into strict domain types (`@dataclass(frozen=True)`, Pydantic models, or `NewType`) at the edge.
  - Validate Polars DataFrame schemas explicitly at ingestion boundaries before passing `pl.LazyFrame` objects deeper into the pipeline.
- **Internal Core (Trust Static Types):**
  - Once data crosses the boundary into core domain functions, rely exclusively on static type guarantees (`mypy`/`pyright`) and explicit state machines.
  - Do not write redundant `isinstance()` checks, defensive `None` checks, or duplicate Pydantic validations inside internal functions when the type signature already forbids invalid states.
  - Keep internal data structures lightweight using frozen `@dataclass` types and `NewType` wrappers rather than heavy runtime validation models.

### Error Handling & Language Precision

- **No Blank Excepts**: Never use `except:`. Always catch specific exceptions.
- **Contextual Wrapping**: Use `raise NewException(...) from e` to preserve stack traces.
- **Logging**: Use standard logging or Loguru. Use `logger.exception()` in catch blocks to capture full tracebacks.
- **ASD-STE100 Compliance**: Write all exceptions, log sentences, and error messages in Simplified Technical English.
  - Use active voice only.
  - Choose one clear meaning per word (e.g., use "correct" instead of "right"; use "show" instead of "display").
  - Keep sentences under 20 words.
  - *Bad example:* "The configuration parameters provided are incorrect, please fix it."
  - *Good example:* "The configuration values are not correct. Change the values."

### Paths & Time

- **UPath**: Do not use `os.path` or `pathlib.Path` for data paths. Use `upath.UPath` to verify compatibility with `s3://` and local paths.
- **UTC Only**: All timestamps must be UTC. Use `libs.utils.dates.current_timestamp()`.

### Concurrency

- When you use Ray, verify tasks are idempotently retryable.
- Handle "Zombie" tasks by verifying if the `run_id` directory still exists in `active/` when the Ray worker is dead.

## 5. Testing, Reliability & Design by Contract Standards

Test code quality is as critical as production code quality. Do not rely solely on basic line or statement coverage.

### 5.1 Unit Testing Structure (GIVEN-WHEN-THEN)

- Use the `pytest` framework.
- Structure test steps clearly using the Arrange-Act-Assert (AAA) pattern.
- Document every test case with a docstring formatted strictly in **GIVEN-WHEN-THEN** structure, adhering to ASD-STE100 rules.

  ```python
  def test_storage_write_atomic():
      """
      GIVEN a target local directory and a valid byte stream.
      WHEN the atomic writer saves the payload.
      THEN the system writes a temporary file and moves it to the target path.
      """
      # Arrange (GIVEN)
      ...
      # Act (WHEN)
      ...
      # Assert (THEN)
      ...
  ```

### 5.2 Property-Based Testing

- Use the `Hypothesis` library to validate data transformations, schema parsers, and Polars DataFrame manipulations.
- Define invariants that must remain true across a wide spectrum of randomized inputs (e.g., max boundaries, empty sets, or corrupted schemas).

### 5.3 Contract Verification & Testing

- **Contracts Must Be Active in Tests:** Run the test suite with Python's `-O` flag **off**. `icontract` decorators are not stripped by `-O`, but `deal` auto-disables under `-O`; neither outcome is acceptable if you expect contracts to catch violations during testing.
- **Contract Fuzzing:** Pair `Hypothesis` property tests with `icontract` / `deal` postconditions so randomized inputs automatically verify invariants. The contract becomes the assertion; Hypothesis generates the inputs.
- **Symbolic Checking:** For critical modules, run Hypothesis with the CrossHair backend (`@settings(backend="crosshair")`) to explore execution paths symbolically in addition to random sampling.
- **Violation Tests:** Write explicit `GIVEN-WHEN-THEN` tests asserting that invalid boundary inputs raise `icontract.ViolationError` (or `deal.ViolationError` / `ValueError` where applicable). A contract without a violation test is an untested contract.
- **Invariant Coverage:** For every `@invariant` and `@verify` clause, confirm at least one test observes the property after the call — otherwise the contract silently passes without verification.

### 5.4 Mutation Testing Guardrails

- Understand that 100% test coverage does not mean tests are effective.
- **Concept**: Mutation tools (e.g., `mutmut`) inject faults (mutants) like swapping `<` with `<=`, or `and` with `or` into the code.
- **Goal**: The test suite must fail ("kill the mutant") when logic changes. A surviving mutant points to an absent assertion or a blind spot in the tests.
- **Action**: Construct assertions defensively. Assert exact boundary states so that any operator mutation triggers an immediate test failure.

### 5.5 Dependency Injection Over Monkeypatching

- **Avoid Monkeypatching:** Do not use `monkeypatch` or `unittest.mock.patch` to override internal functions, module globals, or private attributes unless interfacing with an unavoidable third-party singleton or C-extension.
- **Design for Testability:** Whenever a test seems to require monkeypatching, refactor the production code instead to expose explicit seams:
  - **Constructor/Function Injection:** Pass dependencies (e.g., `FileClient`, clocks, Ray task runners, ClickHouse clients) explicitly as arguments typed against `Protocol` or `ABC` interfaces.
  - **Fakes & Stubs Over Mocks:** Prefer lightweight in-memory fakes (e.g., `fsspec` memory filesystem `memory://` or protocol-compliant stub classes) over brittle patch assertions.
  - **Pure Core, Imperative Shell:** Separate pure state/data transformations from I/O side effects so core logic can be tested directly without patching.

## 6. State Management & State Machines (Python)

- **Avoid Implicit State Machines:** Never represent entity, workflow, or UI lifecycles using multiple boolean flags (e.g., `is_loading`, `is_error`, `is_complete`), loose strings, or scattered `if/elif` checks.
- **Detect & Refactor:** Whenever reviewing or modifying Python code, actively scan for implicit state machines—such as mutually exclusive flags, impossible state combinations (e.g., `is_loading and is_error`), or ad-hoc status mutations. Flag them immediately and refactor the logic into an **explicit state machine**.
- **Python Implementation Standards:**
  - **Finite States & Payloads:** Define valid states explicitly using `enum.Enum` (for simple states) or a union of frozen `@dataclass` types / `typing.Literal` (when states carry state-specific data, making invalid states unrepresentable).
  - **Centralized Transitions:** Isolate all state transition logic inside a single transition function or state machine class (`transition(state, event) -> State`), raising an explicit error on invalid transitions.
  - **Exhaustive Matching:** Use Python `match`/`case` statements for handling states and events, terminating with `typing.assert_never(state)` so static type checkers (mypy/pyright) enforce exhaustiveness.

### Refactoring Pattern Example

**Avoid (Implicit):**

```python
class Order:
    def __init__(self) -> None:
        self.is_pending: bool = True
        self.is_shipped: bool = False
        self.tracking_number: str | None = None
```

**Prefer (Explicit):**

```python
from dataclasses import dataclass
from typing import assert_never


@dataclass(frozen=True)
class Pending:
    pass


@dataclass(frozen=True)
class Shipped:
    tracking_number: str


OrderState = Pending | Shipped


def format_status(state: OrderState) -> str:
    match state:
        case Pending():
            return "Order is pending."
        case Shipped(tracking_number=code):
            return f"Shipped via {code}."
        case _:
            assert_never(state)
```

## 7. Code Quality & Review Standards ("Thermo-Nuclear" Mode)

When writing, refactoring, or reviewing code in this monorepo, apply an uncompromising standard focused on **structural simplicity, maintainability, and abstraction quality**. Be ambitious: actively hunt for **"code judo" moves**—restructurings that preserve behavior while deleting whole branches, helpers, flags, or layers of indirection so the code feels inevitable in hindsight.

### Operating Modes & Tone

- **Active Coding:** Proactively apply these rules while writing or editing code. Decompose bloated modules and refactor messy flows directly rather than patching onto them.
- **On-Demand Reviews:** Be direct, serious, and demanding about quality. Do not soften major maintainability issues into mild suggestions, and do not flood the review with cosmetic nits when structural problems exist.

### Python Monorepo Size & Complexity Ceilings

- **File Ceiling:** Keep modules under **400 lines** (hard ceiling: **500 lines**). Decompose by responsibility before adding new logic to a growing file.
- **Function Ceiling:** Keep functions under **40 lines** (excluding docstrings). Split I/O orchestration from pure transformation.
- **Signature Ceiling:** Limit functions to **5 parameters**; group larger parameter sets into a `@dataclass(frozen=True)`.

### Domain-Specific Simplification ("Code Judo")

- **Pure Polars Plans:** Keep `pl.LazyFrame -> pl.LazyFrame` transformations 100% pure. Push `.collect()`, `UPath` I/O, and ClickHouse sinks to the outer shell. Never use `.iter_rows()` or `.map_elements()` where native Polars expressions apply.
- **Thin Ray & Typer Edges:** Keep `@ray.remote` tasks and Typer `@app.command()` handlers under 25 lines—they should only parse boundary inputs, wire dependencies, and delegate to core functions.
- **Explicit Library Surfaces:** Define `__all__` in `libs/` modules. Never import internal or `_private` symbols from `libs/` inside `apps/`.
- **Delete Over Rearrange:** Prefer eliminating special-case flags, wrapper classes, and sequential orchestration steps over polishing or relocating them.

### Mandatory Self-Check Questions (Run Before Completing Any Change)

Before finalizing code or completing a review, ask:

1. **Code Judo:** Is there a reframing that deletes whole branches, helpers, or concepts rather than rearranging complexity?
2. **Spaghetti Growth:** Did this change bolt ad-hoc conditionals, boolean flags, or special cases onto an existing flow?
3. **Canonical Layer:** Does this logic live in the right package (`libs/` vs `apps/`), or is feature logic leaking into shared paths?
4. **Boundary & State Cleanliness:** Are external inputs parsed at the edge, and are multi-step lifecycles modeled as explicit state machines rather than implicit flags?
5. **Orchestration & Atomicity:** Is independent work running sequentially when it could run in parallel, or can partial updates leave state half-applied?
6. **File & Function Health:** Did this push a module past 400 lines or mix pure transformation with I/O side effects?

### Presumptive Blockers & Review Priority Order

Treat any violation below as a blocker that requires immediate refactoring, prioritized in this order:

1. **Structural regressions** or missed "code judo" opportunities that preserve avoidable complexity.
2. **Spaghetti growth** from scattered special cases, one-off flags, or implicit state machines.
3. **Boundary & type leaks** (`Any`, `cast()`, unparsed external data, or `libs/` importing `apps/`).
4. **Impure core logic** (mixing `UPath`/ClickHouse I/O inside `LazyFrame` transformations or fat `@ray.remote`/`Typer` handlers).
5. **Ceiling violations** (modules exceeding 400–500 lines or functions exceeding 40 lines).
