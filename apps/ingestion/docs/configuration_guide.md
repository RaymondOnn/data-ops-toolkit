# Job Configuration Guide

The Ingestion Engine uses an environment-layered, step-based configuration system powered by OmegaConf and validated by `msgspec.Struct` models. Every run is driven by a `TaskContext` compiled from hierarchical YAML templates.

---

## Configuration Hierarchy

Configurations merge in the following precedence order (lowest to highest):
1. **`defaults.yaml`**: Engine-wide defaults (batch sizes, timeouts, storage roots).
2. **`job.yaml` / `config.yaml` (`default` key)**: Shared job-level defaults and connections.
3. **`dataset` block**: Dataset-specific step definitions, update keys, destinations, and primary keys.
4. **Environment layer (`dev`, `prod`, `local`)**: Target cluster connections and secret bindings.
5. **CLI Overrides**: Runtime flags passed via `--set key=value`.

---

## Modern Step-Based Pipeline Configuration (`config.yaml`)

```yaml
# apps/ingestion/config/jobs/test_job/config.yaml

default:
  job:
    source:
      connection: ${service:mock_data_folder}
    target:
      connection: ${service:clickhouse}
    mode: snapshot

    calls:
      write:
        write_strategy: clone
        working_table: "{dataset.destination}_STG_{YYYY}{MM}{DD}"
        target: "{dataset.destination}"
        object: "{upstream.artifact_folder}"
        expected_count: "{upstream.rows_processed}"

      publish:
        target: "{dataset.destination}"
        staging_location: "{upstream.staging_artifact}"
        expected_count: "{upstream.rows_processed}"

      archive:
        enable_archival: true
        connection: ${service:s3_archive}

  # ── Datasets ─────────────────────────────────────────────────────────────
  datasets:
    orders:
      mode: snapshot
      destination: "TEST.ORDERS"
      primary_keys: [order_id]
      update_key: "updated_at"
      meta_columns:
        run_id: "_run_id"
        partition_date: "_partition"
        loaded_at: "_created_at_ts"

      steps:
        # Step 1: Extract partition into chunked Parquet slices
        - id: "extract_{job_id}_{dataset_id}"
          call: extract
          with:
            object: sample_orders.csv
            batch_size: 50000
            num_workers: 1
            select:
              - order_id AS ORDER_ID
              - customer_id AS CUSTOMER_ID
              - amount AS AMOUNT
              - status AS STATUS
              - updated_at AS UPDATED_AT

        # Step 2: Normalize and transform via Polars SQL / LazyFrame
        - id: "normalize_{dataset_id}"
          call: transform
          inputs:
            raw_orders: "{steps.extract_{job_id}_{dataset_id}.artifact_folder}"
          with:
            steps:
              - id: create_audit_columns
                type: sql
                sources:
                  raw_orders: raw_orders
                cte:
                  - name: data_with_audit_cols
                    from: raw_orders
                    select:
                      - ORDER_ID
                      - CUSTOMER_ID
                      - AMOUNT
                      - STATUS
                      - UPDATED_AT

        # Step 3: Activity into temporary staging table
        - call: write

        # Step 4: Atomic partition promotion into production table
        - call: publish
```

---

## Key Template & Placeholder Rules

1. **Step Reference Binding**:
   - `{steps.<step_id>.<field>}`: Binds an output field from a named upstream step (e.g., `artifact_folder`).
   - `{upstream.<field>}`: Automatically resolves the immediate upstream step's output artifact.
2. **Service Resolution**:
   - `${service:<name>}`: Injects connection dictionaries defined in `config/services.yaml`.
3. **Just-In-Time Secret Resolution**:
   - Values prefixed with `secret://` or `${VAR}` are resolved on the worker node at execution time (ADR-009).
