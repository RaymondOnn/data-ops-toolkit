import msgspec
import pytest
from resilience.retry.policy import RetryPolicy

P = RetryPolicy(max_retries=3, min_backoff=30, max_backoff=600)


def test_backoff_grows_then_caps():
    assert [P.delay(i) for i in range(6)] == [30, 60, 120, 240, 480, 600]


def test_hint_is_a_floor_and_is_capped():
    assert P.delay(0, hint=120) == 120  # floor beats backoff
    assert P.delay(3, hint=10) == 240  # backoff beats small hint
    assert P.delay(0, hint=10_000) == 600  # never above max_backoff


def test_allows_is_retries_not_attempts():
    assert [P.allows(i) for i in range(5)] == [True, True, True, False, False]


def test_zero_retries_never_allows():
    assert not RetryPolicy(max_retries=0).allows(0)


def test_jitter_stays_within_bounds():
    p = RetryPolicy(min_backoff=10, max_backoff=100, jitter=5)
    assert all(10 <= p.delay(0) <= 15 for _ in range(200))
    assert all(p.delay(10) == 100 for _ in range(50))  # cap applies after jitter


def test_frozen():
    with pytest.raises(AttributeError):
        P.max_retries = 9  # type: ignore[misc]


@pytest.mark.parametrize(
    "kw",
    [
        {"max_retries": -1},
        {"min_backoff": 0},
        {"multiplier": 0.5},
        {"jitter": -1},
        {"min_backoff": 5, "max_backoff": 1},
    ],
)
def test_invalid_config_fails_at_construction(kw):
    with pytest.raises(ValueError):
        RetryPolicy(**kw)


def test_matches_previous_executor_behavior():
    """Old: min(600, 2**n * 30) and refuse when retry_count >= 3."""
    for n in range(8):
        assert P.delay(n) == min(600, (2**n) * 30)
    assert P.allows(2) and not P.allows(3)


# --- config decoding (what app.yaml goes through) ---------------------------------


def test_decodes_from_mapping_and_uses_defaults_for_missing_keys():
    p = msgspec.convert({"max_retries": 2, "min_backoff": 30, "max_backoff": 600}, RetryPolicy)
    assert p == RetryPolicy(max_retries=2, min_backoff=30, max_backoff=600)


def test_unknown_key_is_rejected_not_ignored():
    with pytest.raises(msgspec.ValidationError, match="max_retry"):
        msgspec.convert({"max_retry": 5}, RetryPolicy)


def test_invalid_value_is_rejected_when_decoding():
    with pytest.raises(msgspec.ValidationError):
        msgspec.convert({"max_retries": -1}, RetryPolicy)


def test_pickles_for_ray():
    import pickle

    assert pickle.loads(pickle.dumps(P)) == P
