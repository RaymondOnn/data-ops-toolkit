# Dependency Graph

This document illustrates the structural dependencies between modules and the logical execution flow of the ingestion pipeline.

## 1. Module-Level Hierarchy

This graph shows how the `ingestion` app consumes the shared `libs/` layer and how internal components are coupled.

```mermaid
graph TD
    subgraph APPS ["apps/ingestion (The Orchestrator)"]
        CLI["CLI (Typer Entrypoints)"]
        RT["Runtime (Trigger / Daemon)"]
        ORCH["Core Orchestrator"]
        STG["Execution Stages"]
        SRV["Service Adapters"]
    end

    subgraph LIBS ["libs/ (Shared Core Libraries)"]
        DB["libs/database"]
        FILE["libs/file"]
        RES["libs/resilience"]
        STOR["libs/storage"]
        CRED["libs/credentials"]
        UTILS["libs/utils"]
    end

    %% App Internal Dependencies
    CLI --> RT
    RT --> ORCH
    ORCH --> STG
    STG --> SRV

    %% App to Lib Dependencies
    ORCH --> STOR
    ORCH --> RES
    SRV --> DB
    SRV --> FILE
    SRV --> CRED
    STG --> UTILS

    %% Lib to Lib Dependencies
    DB --> CRED
    DB --> RES
    FILE --> CRED
    FILE --> UTILS
    RES --> STOR
```

## 2. Execution Activity Dependencies (The Pipeline)

```mermaid
graph LR
    START((Start)) --> EXTRACT[Extract Activity]
    EXTRACT --> TRANSFORM[Transform Activity]
    TRANSFORM --> WRITE[Write Activity]
    WRITE --> PUBLISH[Publish Activity]
    PUBLISH --> ARCHIVE[Archive Activity]
    ARCHIVE --> END((Finish))

    %% Data Dependencies
    EXTRACT -.->|Parquet Chunks| TRANSFORM
    TRANSFORM -.->|Transformed Parquet| WRITE
    WRITE -.->|Staging Table| PUBLISH
    PUBLISH -.->|Confirmed Target| ARCHIVE

    %% Self-Healing Loops
    TRANSFORM -- Missing Input --> EXTRACT
    WRITE -- Missing Staging --> TRANSFORM
    PUBLISH -- Count Mismatch --> WRITE
```

## Summary of Coupling

- **Loose Coupling (Services)**: Stages interact strictly with abstract interfaces (`Source`, `Sink`, `DatabaseClient`) provided by `ServiceFactory`. Adding Snowflake, Databricks, or Delta Lake requires no core orchestrator modifications.
- **Strong Coupling (State)**: Execution stags are strictly coupled to `ExecutionContext` and `TaskManifestFile` to preserve deterministic state recovery across worker failures.
