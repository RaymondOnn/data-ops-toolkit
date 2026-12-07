# AGENTS.md - Ingestion App (`apps/ingestion`)

This document defines app-specific rules for `apps/ingestion`. Coding agents must also obey all rules in the root `AGENTS.md`.

## 1. Entry Points & Commands

- **Thin Entry Points:** Keep Typer `@app.command()` functions and `@ray.remote` tasks under **25 lines**. Parse boundary inputs, wire dependencies, and call pure core functions immediately.
- **Local Commands:**
  - Show CLI options: `uv run ingestion --help`
  - Run app tests: `uv run pytest apps/ingestion/tests`

## 2. Engine Architecture & Archiving

- **Observer Pattern:** Use observers instead of hard-coded side effects inside core engine loops (`self.drive_engine`).
- **Content-Addressable Storage (CAS):** Use `CASArchiveMixin` for long-term archiving to deduplicate files with SHA-256 hashes.

## 3. Ray Concurrency & Fault Tolerance

- **Idempotent Tasks:** Make all `@ray.remote` tasks safe to retry without duplicate side effects.
- **Zombie Task Recovery:** When a Ray worker stops unexpectedly, check if the `run_id` folder still exists in `active/` before you change state or retry work.

## 4. Boundary & Sink Contracts

- **Ingestion Edge:** Validate raw file schemas (`UPath` JSON, YAML, or Parquet) before you pass `pl.LazyFrame` plans to core functions.
- **ClickHouse Sink:** Run all ClickHouse client writes in the outer imperative shell. Do not execute database writes inside `LazyFrame` transformation functions.

## 5. Package Layout (`src/ingestion/`)

- **`core/`:** Core application logic, activities, contexts, domain models, and orchestrator state machines.
- **`services/`:** External system integrations, including service connectors, metastore repositories, health monitors, and alert dispatchers.
- **`extras/`:** Extension features (`hooks`, `checkpoints`, `quarantine`) planned for promotion into shared `libs/` packages.
- **`utils/`:** Local helper functions and decorators specific to `apps/ingestion`.
- **Shared `libs/` vs. App Modules:** Put generic, reusable primitives in `libs/` (`libs/alerts`, `libs/resilience`, `libs/utils`). Put ingestion-specific wiring and adapters in `apps/ingestion/` (`services/alerts/`, `services/health/`, `utils/`).
