import pytest
from errors import (
    AuthFailure,
    ControlFlowError,
    ErrorDisposition,
    ErrorDomain,
    HostUnreachable,
    InvalidData,
    NonFatalWarning,
    ResourceNotFound,
    TerminalError,
    TransientError,
    WarningCollector,
    WarningRecord,
    catch_exception,
)


def test_exception_disposition_and_domain_defaults() -> None:
    """
    GIVEN concrete exception subclasses in the shared taxonomy.
    WHEN callers inspect disposition and domain attributes.
    THEN each class exposes its expected disposition and domain.
    """
    # Arrange & Act
    auth_err = AuthFailure("bad key", code="E_AUTH", service_name="s3")
    host_err = HostUnreachable("timeout", service_name="clickhouse")
    not_found = ResourceNotFound("missing table")
    data_err = InvalidData("invalid column")
    ctrl_err = ControlFlowError("rewind")
    warn_err = NonFatalWarning("hook failed")

    # Assert
    assert isinstance(auth_err, TerminalError)
    assert auth_err.disposition is ErrorDisposition.TERMINAL
    assert auth_err.domain is ErrorDomain.AUTH
    assert auth_err.code == "E_AUTH"
    assert auth_err.service_name == "s3"

    assert isinstance(host_err, TransientError)
    assert host_err.disposition is ErrorDisposition.TRANSIENT
    assert host_err.domain is ErrorDomain.INFRA

    assert not_found.disposition is ErrorDisposition.TERMINAL
    assert not_found.domain is ErrorDomain.CONFIG
    assert data_err.domain is ErrorDomain.DATA
    assert ctrl_err.disposition is ErrorDisposition.CONTROL_FLOW
    assert warn_err.disposition is ErrorDisposition.WARNING


def test_warning_collector_accumulates_multiple_records() -> None:
    """
    GIVEN an empty WarningCollector.
    WHEN callers record multiple non-fatal warnings across layers.
    THEN the collector stores all records and sums their counts.
    """
    # Arrange
    collector = WarningCollector()

    # Act
    collector.record("extract", "QUARANTINE_ROW", "Skipped bad row.", count=3)
    collector.record(
        "hooks",
        "HOOK_WARN",
        "Archive hook failed.",
        domain=ErrorDomain.INFRA,
        count=1,
    )

    # Assert
    assert collector.has_warnings is True
    assert len(collector.warnings) == 2
    assert collector.total_count == 4
    assert collector.warnings[0].layer == "extract"
    assert collector.warnings[1].domain is ErrorDomain.INFRA


def test_warning_record_rejects_non_positive_count() -> None:
    """
    GIVEN a WarningRecord with count less than 1.
    WHEN the record initializes.
    THEN ValueError is raised.
    """
    with pytest.raises(ValueError, match="at least 1"):
        WarningRecord(layer="extract", code="BAD", message="Invalid.", count=0)


def test_catch_exception_reraises_error() -> None:
    """
    GIVEN a function wrapped with catch_exception.
    WHEN the wrapped function raises a RuntimeError.
    THEN catch_exception logs and re-raises the original error.
    """

    @catch_exception
    def fail() -> None:
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        fail()
