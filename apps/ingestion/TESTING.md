# Testing & Verification Guide

## Test Execution

Run the complete test suite using a single command:

```bash
uv run pytest
```

To run specific testing tiers:

```bash
# Run atomic unit tests
uv run pytest apps/ingestion/tests/unit/

# Run integration and resilience lifecycle tests
uv run pytest apps/ingestion/tests/integration/

# Run tests with property-based Hypothesis coverage
uv run pytest -k "test_dates or test_dict or test_common"
```

## What the Tests Cover

The test suite enforces rigorous software engineering standards across four tiers:

1. **Atomic Logic & Format Handlers**:
   - Verification of `ParquetHandler`, `CSVHandler`, and `JSONHandler` boundary cases (BOM handling, empty streams, encoding edge cases).
   - Template resolution and environment-layered configuration merging in `TaskContextBuilder`.
2. **State & Filesystem Contracts**:
   - Verification of `TaskWorkspace` path formulas, relative symlink creation, and directory portability.
   - Atomic state transitions in `manifest.json` across `PROVISIONED`, `RUNNING`, `SUCCESS`, and `FAILED` states.
3. **Resilience & Self-Healing Scenarios**:
   - **Zombie Task Recovery**: Reconciliation of dead worker PIDs against active Ray handles, ensuring dropped tasks are returned to `PENDING`.
   - **Circuit Breaker Activation**: Verification that 3 consecutive infrastructure failures trip the shared `Diskcache` monitor and halt subsequent tasks without network spam.
   - **Quarantine Threshold Enforcement**: Verification of `QuarantineThresholdExceeded` raises when error rates exceed configured limits.
4. **MCDC & Mutation Resistance**:
   - Strict Modified Condition/Decision Coverage (MCDC) on multi-conditional branching (admission heuristics, backoff calculations).
   - Property-based tests via `Hypothesis` asserting invariants across randomized inputs.

## What the Tests Do Not Cover (Honest Boundaries)

To maintain fast execution without external billing or cluster requirements, the local test suite intentionally avoids:
- **Multi-Node Cloud Clusters**: Tests run against a local Ray instance or isolated processes; distributed multi-node network splits across availability zones are not simulated.
- **Live Cloud Vendor APIs**: Tests use local containerized infrastructure (ClickHouse and LocalStack/Garage S3) rather than live AWS S3 or Snowflake endpoints.
- **Live Hardware Chaos**: Disk space thresholds are verified via mock filesystem vitals rather than physically exhausting host hard drives.
