# AGENTS.md - Data-Ops Toolkit Engineering Standard

This document defines the architecture rules and coding standards for `data-ops-toolkit`. Coding agents must obey all rules in this file when they write or review code.

## 1. Monorepo Architecture & Documentation

- **Directory Structure:**
  - `apps/`: Independent, deployable units (for example, `ingestion`). Each app owns its `src/` folder and entry points.
  - `libs/`: Shared internal libraries (for example, `libs/file`, `libs/utils`). Libraries must not import from `apps/`.
- **Package Management:** Use `uv` for all package operations (`uv run ...`, `uv pip install ...`). Define workspace dependencies in the root `pyproject.toml`. Define local dependencies in each package `pyproject.toml`.
- **Imports:** Use absolute imports (`from libs.file.file import FileClient`). Prevent circular imports between `libs/` with `import-linter`.
- **ASD-STE100 Writing Standard:**
  - Write all Markdown files, docstrings, exceptions, and logs in Simplified Technical English.
  - Use active voice only.
  - Use one clear meaning per word (use "correct" instead of "right"; use "show" instead of "display").
  - Keep procedural sentences under 20 words and descriptive sentences under 25 words.
  - Read `docs/agents/ste100.md` for approved vocabulary and examples.
- **Anti-Drift Documentation Rules:**
  - Keep repository-wide rules in the root `AGENTS.md`.
  - Put package-specific rules in `apps/<name>/AGENTS.md` or `libs/<name>/AGENTS.md`. Pair each file with a `CLAUDE.md` that contains `@AGENTS.md`.
  - Record shared domain terms in `docs/GLOSSARY.md`. Record architecture decisions in `docs/adr/NNN-title.md`.
  - Document public `__all__` exports, CLI options, and boundary schemas only.
  - Update the co-located `README.md` or `AGENTS.md` in the same task when you change a public interface.
  - Run all `uv run ...` commands and verify file paths from the repository root before you document them.

## 2. Core Tech Stack

- **Python 3.11+:** Apply strict static type annotations to all code.
- **Data & Storage:** Use `Polars` (prefer `LazyFrame`) for data processing. Use `fsspec` and `universal-pathlib` (`UPath`) for storage paths (`s3://`, local, Azure). Do not use `os.path` or `pathlib.Path` for data paths.
- **Time:** Use UTC timestamps only via `libs.utils.dates.current_timestamp()`.
- **Orchestration & Sink:** Use `Ray` for distributed tasks, `ClickHouse` for analytical storage, and `Typer` for command-line interfaces.

## 3. Design & State Management

- **Atomic Operations:** Make all state changes atomic. Write data to a temporary file first, then move it with `fs.mv`.
- **Guard Clauses:** Use early returns or early raises to reduce code nesting.
- **Explicit State Machines:**
  - Do not model lifecycles with multiple boolean flags (`is_loading`, `is_error`) or loose strings.
  - Define states with an `Enum` or a union of `@dataclass(frozen=True)` types.
  - Put all transition logic in one `transition(state, event) -> State` function.
  - Handle states with exhaustive `match/case` blocks that end with `typing.assert_never(state)`.
- **Design by Contract (DbC):**
  - Prevent invalid states statically with `NewType`, `@dataclass(frozen=True)`, and consumer-owned `Protocol` classes.
  - Apply `icontract` (`@require`, `@verify`, `@invariant`) or `__post_init__` only at outer module boundaries and state transitions.
  - Do not put runtime contract decorators inside hot inner loops.
  - Do not use bare `assert` statements for runtime checks because `python -O` removes them.
  - Read `docs/agents/patterns.md` for code examples.

## 4. Coding & Static Typing Standards

- **Zero `Any` Policy:** Do not use `typing.Any`, `typing.cast()`, or `# type: ignore`. Type unknown inputs as `object` and narrow them with `isinstance()`, `match/case`, or `TypeGuard` / `TypeIs`.
- **Semantic Primitives:** Wrap domain identifiers in `typing.NewType` (for example, `RunId`, `Sha256Hash`) to prevent argument-swapping bugs.
- **Signatures & Collections:** Accept read-only types (`Sequence[T]`, `Mapping[K, V]`, `Iterable[T]`) in function parameters. Use `@dataclass(frozen=True)` or Pydantic models instead of raw dictionaries.
- **Boundary vs. Core Typing:**
  - *External Boundaries:* Type raw inputs from CLI, files, ClickHouse, and Ray as `object` or `Mapping[str, object]`. Parse raw inputs into strict domain types at the edge. Validate Polars schemas at ingestion boundaries.
  - *Internal Core:* Trust static types after validation. Pass `mypy --strict` or `pyright` strict mode with zero errors. Remove redundant `isinstance()` or `None` checks inside internal functions.
- **Error Handling:** Do not use bare `except:`. Catch specific exceptions, preserve tracebacks with `raise NewException(...) from e`, and log errors with `logger.exception()`.

## 5. Testing & Reliability

- **Test Structure:** Use `pytest` with Arrange-Act-Assert blocks. Write a `GIVEN-WHEN-THEN` docstring in ASD-STE100 English for every test.
- **Contract & Property Verification:**
  - Run `pytest` with Python's `-O` flag disabled so runtime contracts stay active.
  - Combine `Hypothesis` property tests with `icontract` postconditions. Use `@settings(backend="crosshair")` on critical modules.
  - Write explicit violation tests that expect `icontract.ViolationError` for every boundary contract.
  - Confirm that at least one test observes every `@verify` and `@invariant` clause.
- **Mutation Testing:** Write exact boundary assertions so `mutmut` catches operator changes (`<` vs `<=`, `and` vs `or`).
- **Dependency Injection:** Do not use `monkeypatch` or `unittest.mock.patch` on internal code. Inject dependencies through `Protocol` or `ABC` interfaces and test with in-memory fakes (such as `memory://`).
- Read `docs/agents/testing.md` for test templates.

## 6. Code Quality & Review Standards ("Thermo-Nuclear" Mode)

Look for "code judo" restructurings that keep behavior while deleting branches, flags, helpers, and indirection. Give direct, uncompromising feedback in code reviews.

- **Size Limits:**
  - Keep modules under **400 lines** (hard limit: **500 lines**).
  - Keep functions under **40 lines** (excluding docstrings).
  - Limit functions to **5 parameters** (group extra parameters into a `@dataclass(frozen=True)`).
- **Monorepo Simplification:**
  - Keep `pl.LazyFrame -> pl.LazyFrame` functions pure. Move `.collect()`, `UPath` I/O, and ClickHouse writes to the outer shell.
  - Do not use `.iter_rows()` or `.map_elements()` when native Polars expressions solve the task.
  - Define `__all__` in every `libs/` module. Do not import `_private` symbols across packages.
- **Review Blockers (Priority Order):**
  1. Structural regressions or missed simplification opportunities.
  2. Spaghetti growth (ad-hoc flags, scattered conditionals, or implicit state machines).
  3. Boundary or type leaks (`Any`, `cast()`, unparsed inputs, or `libs/` importing `apps/`).
  4. Impure core functions (I/O inside `LazyFrame` plans or large entry points).
  5. Module (>400–500 lines) or function (>40 lines) size violations.

## 7. Data Engineering First Principles

Reason from **data physics** (disk I/O, network transfer, memory, CPU cache) before adding pipeline steps or abstractions.

1. **Challenge Data Movement:** Push filtering and aggregation down to the source (SQL, DuckDB, ClickHouse) before pulling bytes into Python.
2. **Delete Steps Before Optimizing:** Remove redundant staging files, unused columns, and wrapper classes around pure `pl.LazyFrame -> pl.LazyFrame` transforms.
3. **Right-Size Compute:** Run single-node Polars or DuckDB until data size or isolation requires Ray. Do not distribute work that fits in memory or on local NVMe.
4. **Minimize I/O & Copies:** Project columns and filter predicates at scan time (`pl.scan_parquet`), stream chunks, and keep data in Arrow/Polars buffers end-to-end.
5. **Guarantee Idempotency:** Design every run so repeating the same inputs produces the exact same target state without duplicates.
