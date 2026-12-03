from collections.abc import Iterator
from unittest.mock import patch

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from storage.cache.memory import MemoryCache


@pytest.fixture()
def cache() -> Iterator[MemoryCache]:
    """GIVEN a fresh MemoryCache,
    WHEN the fixture yields,
    THEN the caller receives an empty cache.
    """
    c = MemoryCache()
    yield c
    c.close()


# ---------------------------------------------------------------------------
# CRUD — poison-value safety net
# ---------------------------------------------------------------------------


class TestCrud:
    """Core operations. Each test maps to an ingestion-visible behavior."""

    def test_get_missing_returns_default(self, cache: MemoryCache) -> None:
        """GIVEN an empty cache,
        WHEN we get a missing key with a sentinel default,
        THEN the return value is that exact sentinel.
        """
        sentinel = object()
        assert cache.get("missing", sentinel) is sentinel

    def test_set_get_roundtrip(self, cache: MemoryCache) -> None:
        """GIVEN an empty cache,
        WHEN we set then get a dict,
        THEN the return value equals the exact stored dict.
        """
        cache.set("k", {"a": 1})
        assert cache.get("k") == {"a": 1}

    def test_add_never_overwrites(self, cache: MemoryCache) -> None:
        """GIVEN a key set to 1,
        WHEN we add the same key with 2,
        THEN the return value is False and get returns exactly 1.

        This protects in-flight dedup buffers from silent overwrite.
        """
        cache.set("k", 1)
        assert cache.add("k", 2) is False
        assert cache.get("k") == 1

    def test_replace_requires_existing(self, cache: MemoryCache) -> None:
        """GIVEN an empty cache,
        WHEN we replace a missing key,
        THEN the return value is False and the key stays absent.
        """
        assert cache.replace("k", 1) is False
        assert cache.exists("k") is False

    def test_pop_returns_value_and_removes(self, cache: MemoryCache) -> None:
        """GIVEN an existing key,
        WHEN we pop it,
        THEN the return value equals the stored value and the key is gone.
        """
        cache.set("k", 5)
        assert cache.pop("k") == 5
        assert cache.exists("k") is False

    def test_delete_existing_returns_true(self, cache: MemoryCache) -> None:
        """GIVEN an existing key,
        WHEN we delete it,
        THEN the return value is True and the key is gone.
        """
        cache.set("k", 1)
        assert cache.delete("k") is True
        assert cache.exists("k") is False

    def test_size_counts_exactly(self, cache: MemoryCache) -> None:
        """GIVEN an empty cache,
        WHEN we set exactly 3 keys,
        THEN size returns exactly 3.
        """
        for i in range(3):
            cache.set(f"k{i}", i)
        assert cache.size() == 3

    def test_clear_empties_cache(self, cache: MemoryCache) -> None:
        """GIVEN 3 keys,
        WHEN we clear,
        THEN size returns exactly 0.
        """
        for i in range(3):
            cache.set(f"k{i}", i)
        cache.clear()
        assert cache.size() == 0


# ---------------------------------------------------------------------------
# TTL — deterministic clock, not sleep
# ---------------------------------------------------------------------------


class TestTTL:
    """TTL boundary tests with a patched clock. Sleep-based tests are flaky on CI."""

    def test_positive_ttl_key_present_now(self, cache: MemoryCache) -> None:
        """GIVEN a value with ttl=60,
        WHEN we get it at once,
        THEN the value is present.
        """
        cache.set("k", 1, ttl=60)
        assert cache.get("k") == 1

    def test_ttl_none_never_expires(self, cache: MemoryCache) -> None:
        """GIVEN a value with ttl=None,
        WHEN we get it at once,
        THEN the value is present.
        """
        cache.set("k", 1, ttl=None)
        assert cache.get("k") == 1

    def test_expiry_boundary_is_strict(self, cache: MemoryCache) -> None:
        """GIVEN a value with ttl=10 at time T,
        WHEN we patch time to exactly T+10 (the boundary),
        THEN the value is still present because the check is `expiry < now`.

        A mutation of `<` to `<=` makes this test fail. This is the single
        most important TTL assertion for ingestion dedup correctness.
        """
        base = 1_000_000.0
        with patch("libs.storage.cache.memory.time.time", return_value=base):
            cache.set("k", 1, ttl=10)

        with patch("libs.storage.cache.memory.time.time", return_value=base + 10):
            assert cache.get("k") == 1

        with patch("libs.storage.cache.memory.time.time", return_value=base + 10.001):
            assert cache.get("k") is None

    def test_expired_entries_are_pruned_on_access(self, cache: MemoryCache) -> None:
        """GIVEN 3 keys with ttl=1,
        WHEN the clock advances past expiry and we read size,
        THEN size returns exactly 0.

        This protects against unbounded memory growth under sustained load.
        """
        base = 1_000_000.0
        with patch("libs.storage.cache.memory.time.time", return_value=base):
            for i in range(3):
                cache.set(f"k{i}", i, ttl=1)

        with patch("libs.storage.cache.memory.time.time", return_value=base + 2):
            assert cache.size() == 0


# ---------------------------------------------------------------------------
# Namespace isolation
# ---------------------------------------------------------------------------


class TestNamespaceIsolation:
    """Two jobs sharing a process must not see each other's buffers."""

    def test_namespaced_keys_are_isolated(self) -> None:
        """GIVEN two caches with different namespaces,
        WHEN we set a key in cache A,
        THEN cache B returns None for that key.
        """
        a = MemoryCache(namespace="a")
        b = MemoryCache(namespace="b")
        a.set("k", 1)
        assert b.get("k") is None
        assert a.get("k") == 1

    def test_clear_only_affects_own_namespace(self) -> None:
        """GIVEN two namespaced caches,
        WHEN we clear cache A,
        THEN cache A holds exactly 0 keys and cache B keeps exactly 1 key.

        This is the MCDC pair for the `if self._prefix:` branch in clear().
        """
        a = MemoryCache(namespace="a")
        b = MemoryCache(namespace="b")
        a.set("k", 1)
        b.set("k", 2)
        a.clear()
        assert a.size() == 0
        assert b.size() == 1

    def test_iterkeys_strips_prefix(self) -> None:
        """GIVEN a namespaced cache with key 'foo',
        WHEN we iterate keys,
        THEN the yielded key is exactly 'foo'.
        """
        c = MemoryCache(namespace="ns")
        c.set("foo", 1)
        assert list(c.iterkeys()) == ["foo"]


# ---------------------------------------------------------------------------
# iterkeys patterns — cleanup safety
# ---------------------------------------------------------------------------


class TestIterkeysPatterns:
    """Pattern matching. A cleanup job with a broken pattern deletes wrong keys."""

    @pytest.mark.parametrize(
        ("pattern", "expected"),
        [
            (None, {"alpha", "beta", "gamma"}),
            ("a*", {"alpha"}),
            ("a?", {"alpha"} - {"alpha"} | set()),  # 'a?' matches 'aX' exactly; none here
            ("z*", set()),
        ],
    )
    def test_pattern_selects_exactly(
        self, cache: MemoryCache, pattern: str | None, expected: set[str]
    ) -> None:
        """GIVEN keys alpha, beta, gamma,
        WHEN we iterate with the given pattern,
        THEN the result set equals exactly the expected set.
        """
        for k in ("alpha", "beta", "gamma"):
            cache.set(k, 1)
        assert set(cache.iterkeys(pattern)) == expected

    def test_question_mark_matches_one_character_only(self, cache: MemoryCache) -> None:
        """GIVEN keys a1 and a12,
        WHEN we iterate with pattern 'a?',
        THEN the result set equals exactly {a1}.
        """
        cache.set("a1", 1)
        cache.set("a12", 2)
        assert set(cache.iterkeys("a?")) == {"a1"}


# ---------------------------------------------------------------------------
# Property-based — one invariant, cheap
# ---------------------------------------------------------------------------


class TestPropertyBased:
    """One Hypothesis invariant covers the set/get/delete roundtrip."""

    @settings(max_examples=30, deadline=None)
    @given(
        pairs=st.lists(
            st.tuples(st.text(min_size=1, max_size=8), st.integers()),
            min_size=1,
            max_size=15,
        )
    )
    def test_set_get_delete_invariant(self, pairs: list[tuple[str, int]]) -> None:
        """GIVEN random key/value pairs,
        WHEN we set each, read each back, then delete each,
        THEN every read equals the last value set for its key and size
        ends at exactly 0.
        """
        c = MemoryCache()
        try:
            expected: dict[str, int] = {}
            for k, v in pairs:
                c.set(k, v)
                expected[k] = v
            for k, v in expected.items():
                assert c.get(k) == v
            assert c.size() == len(expected)
            for k in expected:
                assert c.delete(k) is True
            assert c.size() == 0
        finally:
            c.close()
