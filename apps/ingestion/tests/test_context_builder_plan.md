# Test Plan: TaskContextBuilder — OmegaConf Migration

> Tests to write after the Dynaconf → OmegaConf migration.
> All existing `test_builder.py` tests are **outdated** and should be replaced with the scenarios below.

---

## Files Under Test

| Module | Path |
| :--- | :--- |
| `TaskContextBuilder` | [`src/core/contexts/builder/builder.py`](../src/core/contexts/builder/builder.py) |
| `resolve_partition_date` | [`src/core/contexts/builder/utils.py`](../src/core/contexts/builder/utils.py) |
| `parse_cli_overrides` | [`src/core/contexts/builder/builder.py`](../src/core/contexts/builder/builder.py) |
| `_select_env` | [`src/core/contexts/builder/builder.py`](../src/core/contexts/builder/builder.py) |

---

## 1. Unit Tests: `parse_cli_overrides`

These are standalone and do not require config files or OmegaConf.

### TC-1.1: Global scalar override
```
GIVEN ["batch_size=1000", "debug=true"]
WHEN  parse_cli_overrides is called
THEN  result["_global"]["batch_size"] == 1000
AND   result["_global"]["debug"] is True
```

### TC-1.2: Dataset-scoped override
```
GIVEN ["timeout=30", "orders:batch_size=50", "inventory:batch_size=10"]
WHEN  parse_cli_overrides is called
THEN  result["_global"]["timeout"] == 30
AND   result["orders"]["batch_size"] == 50
AND   result["inventory"]["batch_size"] == 10
```

### TC-1.3: None/empty returns empty global scope
```
GIVEN settings=None
THEN  result == {"_global": {}}
```

---

## 2. Unit Tests: `_select_env` / YAML Layering

These test the OmegaConf merge logic in isolation.

### TC-2.1: Default keys are used when env has no override
```
GIVEN a DictConfig with:
        default:
          workspace_dir: "./.workspace"
          timeout: 45
      AND env = "local" (no local section present)
THEN  selected["workspace_dir"] == "./.workspace"
AND   selected["timeout"] == 45
```

### TC-2.2: Environment section overrides default
```
GIVEN a DictConfig with:
        default:
          secret_provider:
            key: "env_file"
        local:
          secret_provider:
            key: "local_file"
            path: "./secrets.json"
      AND env = "local"
THEN  selected["secret_provider"]["key"] == "local_file"
AND   selected["secret_provider"]["path"] == "./secrets.json"
```

### TC-2.3: Deep merge preserves default subkeys not in overlay
```
GIVEN default has cache.key = "diskcache" AND cache.timeout = 30
      AND env has cache.key = "redis" (no timeout)
THEN  selected["cache"]["key"] == "redis"
AND   selected["cache"]["timeout"] == 30       # retained from default
```

---

## 3. Unit Tests: `TaskContextBuilder._resolve_service_refs`

### TC-3.1: service_ref is replaced with connection dict
```
GIVEN config_dict = {"extract": {"service_ref": "clickhouse"}}
      AND services_dict = {"clickhouse": {"host": "localhost", "port": 8123}}
WHEN  _resolve_service_refs called
THEN  result["extract"]["connection"]["host"] == "localhost"
AND   "service_ref" key is absent from result
```

### TC-3.2: Nested service_ref inside steps list
```
GIVEN config_dict with steps[0]["with"]["service_ref"] = "s3_archive"
      AND services_dict has s3_archive definition
THEN  steps[0]["with"]["connection"] is populated
AND   "service_ref" key is absent
```

### TC-3.3: Unknown service_ref logs warning and sets connection=None
```
GIVEN service_ref = "nonexistent_service"
      AND services_dict does not contain that key
THEN  result path has "connection" = None
AND   a WARNING is logged
```

---

## 4. Unit Tests: `TaskContextBuilder._resolve_merged_config`

### TC-4.1: Activity defaults from 'calls' are injected into steps
```
GIVEN defaults = {"calls": {"extract": {"num_workers": 10}}}
      AND raw_ds = {"steps": [{"call": "extract", "with": {"batch_size": 5}}]}
WHEN  _resolve_merged_config called
THEN  steps[0]["with"]["num_workers"] == 10     # from calls default
AND   steps[0]["with"]["batch_size"] == 5       # dataset override preserved
```

### TC-4.2: Dataset-level 'with' values override 'calls' defaults
```
GIVEN defaults calls.write.write_strategy = "skeleton_clone"
      AND dataset step with.write_strategy = "clone"
THEN  steps[0]["with"]["write_strategy"] == "clone"
```

### TC-4.3: 'calls' key is removed from merged output
```
THEN "calls" not in result
```

### TC-4.4: Missing 'calls' section does not raise
```
GIVEN merged config has steps but no calls key
THEN  result["steps"] is populated unchanged
AND   no exception raised
```

---

## 5. Integration Tests: `TaskContextBuilder.build`

These require the real config files under `config/` to exist (or fixture copies).

### TC-5.1: Builds a TaskContext for an existing dataset
```
GIVEN builder = TaskContextBuilder(env="local")
      AND job "test_job" has dataset "orders" defined
WHEN  builder.build(job_id="test_job", dataset_ids="orders", partition_date="2026-01-01")
THEN  ctx is a TaskContext
AND   ctx.job_id == "test_job"
AND   ctx.dataset_id == "orders"
AND   ctx.partition_date == "2026-01-01"
AND   len(ctx.steps) >= 1
```

### TC-5.2: Service connection block is populated in StepContext
```
GIVEN builder.build("test_job", "orders", ...)
THEN  extract_step.config.connection is not None
AND   extract_step.config.connection["type"] == "file"  # from mock_data_folder
```

### TC-5.3: Missing dataset_id is skipped with an error log
```
GIVEN dataset_ids = {"orders", "nonexistent"}
THEN  contexts contains exactly 1 entry (for "orders")
AND   a LOG.error is emitted for "nonexistent"
```

### TC-5.4: CLI overrides propagate into TaskContext.overrides
```
GIVEN overrides = parse_cli_overrides(["orders:batch_size=99"])
      AND builder.build(..., dataset_ids="orders", overrides=overrides)
THEN  ctx.overrides.get("batch_size") == 99
```

### TC-5.5: Missing job config raises FileNotFoundError
```
GIVEN job_id = "does_not_exist"
THEN  FileNotFoundError is raised
```

---

## 6. Integration Tests: `TaskContextBuilder.build_execution_context`

### TC-6.1: Workspace directory is created
```
GIVEN builder = TaskContextBuilder(env="local")
      AND workspace_dir in app.yaml points to a tmp_path
WHEN  build_execution_context() called
THEN  exec_ctx.workspace_dir.exists() is True
```

### TC-6.2: meta_db connection is resolved from services.yaml
```
WHEN  build_execution_context() called
THEN  exec_ctx.metadata_db_config["host"] is not None   # resolved from clickhouse service
```

### TC-6.3: PEX paths are None when not configured
```
GIVEN app.yaml has no code_pex_path or deps_pex_path
THEN  exec_ctx.code_pex_path is None
AND   exec_ctx.deps_pex_path is None
```

---

## 7. Regression: Env Variable Resolution (was `test_expand_env_vars`)

The old `expand_env_vars` / `interpolate_env_vars` in `utils.py` is no longer the primary
resolution path (OmegaConf handles this natively). The following cover the remaining
custom resolution in `resolve_strings` / `TemplateEngine`:

### TC-7.1: `${YYYY}` macro resolves to current year
```
GIVEN a config value containing "{YYYY}"
THEN  resolved value matches str(datetime.now().year)
```

### TC-7.2: `{dataset.destination}` resolves from context scope
```
GIVEN context_vars["dataset"]["destination"] = "TEST.ORDERS"
      AND template string "{dataset.destination}_STG"
THEN  resolved == "TEST.ORDERS_STG"
```

---

## Notes

- Tests that require the filesystem should use `tmp_path` and copy relevant config fixtures
  into the temp directory rather than relying on the real `config/` tree.
- The `resolve_strings` / `TemplateEngine` tests belong in `test_template.py` (separate file).
- OmegaConf `${oc.env:VAR,default}` resolution is validated at the YAML loading level;
  mock env vars with `monkeypatch.setenv` in integration tests.
