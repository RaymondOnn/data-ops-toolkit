# from __future__ import annotations

import time
from collections.abc import Iterator
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from storage.cache.diskcache import DiskCache

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def cache(tmp_path: Path) -> Iterator[DiskCache]:
    """GIVEN a fresh DiskCache in a temporary directory,
    WHEN the fixture yields,
    THEN the caller receives an empty cache.
    """
    c = DiskCache(directory=tmp_path / "cache")
    yield c
    c.close()


@pytest.fixture()
def ns_cache(tmp_path: Path) -> Iterator[DiskCache]:
    """GIVEN a fresh namespaced DiskCache,
    WHEN the fixture yields,
    THEN the caller receives an empty cache with namespace 'ns'.
    """
    c = DiskCache(directory=tmp_path / "cache_ns", namespace="ns")
    yield c
    c.close()


# ---------------------------------------------------------------------------
# Core CRUD — poison-key safety net
# ---------------------------------------------------------------------------


class TestCrud:
    """Core operations. Every test maps to a failure mode that stops ingestion."""

    def test_get_missing_returns_default(self, cache: DiskCache) -> None:
        """GIVEN an empty cache,
        WHEN we get a missing key with a default,
        THEN the return value is exactly that default.
        """
        assert cache.get("missing", "d") == "d"

    def test_set_then_get_roundtrip(self, cache: DiskCache) -> None:
        """GIVEN an empty cache,
        WHEN we set then get a dict,
        THEN the return value equals the exact stored dict.
        """
        cache.set("k", {"a": 1})
        assert cache.get("k") == {"a": 1}

    def test_set_last_write_wins(self, cache: DiskCache) -> None:
        """GIVEN a key set to 1,
        WHEN we set the same key to 2,
        THEN get returns exactly 2.
        """
        cache.set("k", 1)
        cache.set("k", 2)
        assert cache.get("k") == 2

    def test_add_never_overwrites(self, cache: DiskCache) -> None:
        """GIVEN a key set to 1,
        WHEN we add the same key with 2,
        THEN the return value is False and get returns exactly 1.

        This protects in-flight locks from silent overwrite.
        """
        cache.set("k", 1)
        assert cache.add("k", 2) is False
        assert cache.get("k") == 1

    def test_add_new_key_returns_true(self, cache: DiskCache) -> None:
        """GIVEN an empty cache,
        WHEN we add a new key,
        THEN the return value is True and get returns the value.
        """
        assert cache.add("k", 1) is True
        assert cache.get("k") == 1

    def test_replace_requires_existing(self, cache: DiskCache) -> None:
        """GIVEN an empty cache,
        WHEN we replace a missing key,
        THEN the return value is False and the key stays absent.
        """
        assert cache.replace("k", 1) is False
        assert cache.exists("k") is False

    def test_replace_updates_value(self, cache: DiskCache) -> None:
        """GIVEN a key set to 1,
        WHEN we replace it with 2,
        THEN the return value is True and get returns exactly 2.
        """
        cache.set("k", 1)
        assert cache.replace("k", 2) is True
        assert cache.get("k") == 2

    def test_delete_existing_returns_true(self, cache: DiskCache) -> None:
        """GIVEN an existing key,
        WHEN we delete it,
        THEN the return value is True and the key is gone.
        """
        cache.set("k", 1)
        assert cache.delete("k") is True
        assert cache.exists("k") is False

    def test_delete_missing_returns_false(self, cache: DiskCache) -> None:
        """GIVEN an empty cache,
        WHEN we delete a missing key,
        THEN the return value is False.
        """
        assert cache.delete("k") is False

    def test_pop_returns_value_and_removes(self, cache: DiskCache) -> None:
        """GIVEN an existing key,
        WHEN we pop it,
        THEN the return value equals the stored value and the key is gone.
        """
        cache.set("k", 5)
        assert cache.pop("k") == 5
        assert cache.exists("k") is False

    def test_pop_missing_returns_default(self, cache: DiskCache) -> None:
        """GIVEN an empty cache,
        WHEN we pop a missing key with a default,
        THEN the return value is exactly that default.
        """
        assert cache.pop("missing", "d") == "d"

    def test_size_counts_exactly(self, cache: DiskCache) -> None:
        """GIVEN an empty cache,
        WHEN we set exactly 3 keys,
        THEN size returns exactly 3.
        """
        for i in range(3):
            cache.set(f"k{i}", i)
        assert cache.size() == 3

    def test_clear_empties_cache(self, cache: DiskCache) -> None:
        """GIVEN 3 keys,
        WHEN we clear,
        THEN size returns exactly 0.
        """
        for i in range(3):
            cache.set(f"k{i}", i)
        cache.clear()
        assert cache.size() == 0

    def test_stats_reports_size_and_directory(self, cache: DiskCache) -> None:
        """GIVEN one key,
        WHEN we read stats,
        THEN stats reports size 1 and a directory key.
        """
        cache.set("k", 1)
        s = cache.stats()
        assert s["size"] == 1
        assert "directory" in s


# ---------------------------------------------------------------------------
# Persistence — the ingestion failure mode we were missing
# ---------------------------------------------------------------------------


class TestPersistence:
    """Restart survival. In-flight locks must survive a worker restart."""

    def test_data_survives_close_and_reopen(self, tmp_path: Path) -> None:
        """GIVEN a cache that holds one key,
        WHEN we close it and reopen a new cache on the same directory,
        THEN the new cache returns the exact stored value.
        """
        directory = tmp_path / "persist"
        first = DiskCache(directory=directory)
        first.set("lock:job-42", {"owner": "worker-1"})
        first.close()

        second = DiskCache(directory=directory)
        try:
            assert second.get("lock:job-42") == {"owner": "worker-1"}
        finally:
            second.close()

    def test_namespaced_data_survives_reopen(self, tmp_path: Path) -> None:
        """GIVEN a namespaced cache that holds one key,
        WHEN we close and reopen with the same directory and namespace,
        THEN the new cache returns the exact stored value under the same key.
        """
        directory = tmp_path / "persist_ns"
        first = DiskCache(directory=directory, namespace="stage-a")
        first.set("cursor", 100)
        first.close()

        second = DiskCache(directory=directory, namespace="stage-a")
        try:
            assert second.get("cursor") == 100
        finally:
            second.close()


# ---------------------------------------------------------------------------
# Namespace isolation — cross-stage wipe protection
# ---------------------------------------------------------------------------


class TestNamespaceIsolation:
    """Two ingestion stages must not wipe each other's keys."""

    def test_namespaced_iterkeys_strips_prefix(self, ns_cache: DiskCache) -> None:
        """GIVEN a namespaced cache with key 'foo',
        WHEN we iterate keys,
        THEN the yielded key is exactly 'foo'.
        """
        ns_cache.set("foo", 1)
        assert list(ns_cache.iterkeys()) == ["foo"]

    def test_clear_only_affects_own_namespace(self, tmp_path: Path) -> None:
        """GIVEN two namespaced caches on the same directory,
        WHEN we clear cache A,
        THEN cache A holds exactly 0 keys and cache B still returns its value.

        This is the MCDC pair for the `if self._prefix:` branch in clear().
        """
        directory = tmp_path / "shared"
        a = DiskCache(directory=directory, namespace="stage-a")
        b = DiskCache(directory=directory, namespace="stage-b")
        try:
            a.set("k", 1)
            b.set("k", 2)
            a.clear()
            assert a.size() == 0
            assert b.size() == 1
            assert b.get("k") == 2
        finally:
            a.close()
            b.close()

    def test_clear_unprefixed_empties_cache(self, cache: DiskCache) -> None:
        """GIVEN a non-namespaced cache with 2 keys,
        WHEN we clear,
        THEN size returns exactly 0.

        This is the MCDC pair for the `else:` branch in clear().
        """
        cache.set("a", 1)
        cache.set("b", 2)
        cache.clear()
        assert cache.size() == 0


# ---------------------------------------------------------------------------
# iterkeys — cleanup job overreach / underreach protection
# ---------------------------------------------------------------------------


class TestIterkeysPatterns:
    """Pattern matching. A cleanup job that overreaches deletes live locks."""

    def test_no_pattern_returns_all(self, cache: DiskCache) -> None:
        """GIVEN keys alpha, beta, gamma,
        WHEN we iterate without a pattern,
        THEN the result set equals exactly {alpha, beta, gamma}.
        """
        for k in ("alpha", "beta", "gamma"):
            cache.set(k, 1)
        assert set(cache.iterkeys()) == {"alpha", "beta", "gamma"}

    def test_star_pattern(self, cache: DiskCache) -> None:
        """GIVEN keys a1, a2, b1,
        WHEN we iterate with pattern 'a*',
        THEN the result set equals exactly {a1, a2}.
        """
        for k in ("a1", "a2", "b1"):
            cache.set(k, 1)
        assert set(cache.iterkeys("a*")) == {"a1", "a2"}

    def test_question_mark_matches_one_character_only(self, cache: DiskCache) -> None:
        """GIVEN keys a1 and a12,
        WHEN we iterate with pattern 'a?',
        THEN the result set equals exactly {a1}.

        A mutation of '?' handling to '*' would return both keys and this
        test would fail.
        """
        cache.set("a1", 1)
        cache.set("a12", 2)
        assert set(cache.iterkeys("a?")) == {"a1"}

    def test_case_sensitive_match(self, cache: DiskCache) -> None:
        """GIVEN keys 'abc' and 'ABC',
        WHEN we iterate with pattern 'abc',
        THEN the result set equals exactly {'abc'}.

        A mutation from fnmatchcase to fnmatch would return both keys.
        """
        cache.set("abc", 1)
        cache.set("ABC", 2)
        assert set(cache.iterkeys("abc")) == {"abc"}

    def test_no_match_returns_empty(self, cache: DiskCache) -> None:
        """GIVEN keys a1 and b1,
        WHEN we iterate with pattern 'z*',
        THEN the result set equals the empty set.
        """
        cache.set("a1", 1)
        cache.set("b1", 2)
        assert set(cache.iterkeys("z*")) == set()

    def test_namespaced_pattern_prefixed_pattern_not_double_prefixed(
        self, ns_cache: DiskCache
    ) -> None:
        """GIVEN a namespaced cache with key a1,
        WHEN we iterate with pattern 'ns:a*' (already prefixed),
        THEN the result set equals exactly {a1}.

        A mutation that drops the startswith check would double-prefix and
        return the empty set; the assertion catches it.
        """
        ns_cache.set("a1", 1)
        assert set(ns_cache.iterkeys("ns:a*")) == {"a1"}

    def test_namespaced_pattern_unprefixed_pattern_gets_prefixed(self, ns_cache: DiskCache) -> None:
        """GIVEN a namespaced cache with keys a1 and b1,
        WHEN we iterate with pattern 'a*' (not prefixed),
        THEN the result set equals exactly {a1}.
        """
        ns_cache.set("a1", 1)
        ns_cache.set("b1", 2)
        assert set(ns_cache.iterkeys("a*")) == {"a1"}


# ---------------------------------------------------------------------------
# TTL — stale-lock protection with a controlled clock
# ---------------------------------------------------------------------------


class TestTTL:
    """TTL must actually expire. A stale lock blocks a queue forever."""

    def test_positive_ttl_key_present_now(self, cache: DiskCache) -> None:
        """GIVEN a value with ttl=60,
        WHEN we get it at once,
        THEN the value is present.
        """
        cache.set("k", 1, ttl=60)
        assert cache.get("k") == 1

    def test_ttl_expires_after_advancing_clock(
        self, cache: DiskCache, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """GIVEN a value with ttl=1 second,
        WHEN we advance the wall clock by 2 seconds and get it,
        THEN the return value is the default.

        We patch time.time so the test is deterministic and not sleep-based.
        This catches mutations that drop the `expire=` argument.
        """
        base = time.time()
        cache.set("k", 1, ttl=1)

        # Patch time.time inside the diskcache module's view of time.
        # diskcache reads time via its own import; patching the module's
        # `time` reference keeps us robust across diskcache versions.
        import diskcache.core as _dc_core

        monkeypatch.setattr(_dc_core.time, "time", lambda: base + 2)

        assert cache.get("k") is None

    def test_ttl_none_never_expires(self, cache: DiskCache) -> None:
        """GIVEN a value with ttl=None,
        WHEN we get it at once,
        THEN the value is present.
        """
        cache.set("k", 1, ttl=None)
        assert cache.get("k") == 1


# ---------------------------------------------------------------------------
# Resilience — poison key and corrupt disk protection
# ---------------------------------------------------------------------------


class TestResilience:
    """The `except` blocks exist to keep the worker alive. Test them."""

    def test_delete_returns_false_on_internal_error(
        self, cache: DiskCache, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """GIVEN the internal cache raises during delete,
        WHEN we call delete,
        THEN the return value is False and no exception escapes.
        """

        def boom(*a, **kw):
            raise RuntimeError("corrupt")

        monkeypatch.setattr(cache._cache, "__contains__", boom)
        assert cache.delete("k") is False

    def test_pop_returns_default_on_internal_error(
        self, cache: DiskCache, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """GIVEN the internal cache raises during pop,
        WHEN we call pop with a default,
        THEN the return value is exactly that default.
        """

        def boom(*a, **kw):
            raise RuntimeError("corrupt")

        monkeypatch.setattr(cache._cache, "pop", boom)
        assert cache.pop("k", "d") == "d"

    def test_add_returns_false_on_internal_error(
        self, cache: DiskCache, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """GIVEN the internal cache raises during add,
        WHEN we call add,
        THEN the return value is False.
        """

        def boom(*a, **kw):
            raise RuntimeError("corrupt")

        monkeypatch.setattr(cache._cache, "add", boom)
        assert cache.add("k", 1) is False

    def test_size_returns_zero_on_internal_error(
        self, cache: DiskCache, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """GIVEN the internal cache raises during size read,
        WHEN we call size,
        THEN the return value is exactly 0.
        """

        def boom(*a, **kw):
            raise RuntimeError("corrupt")

        monkeypatch.setattr(cache._cache, "__len__", boom)
        assert cache.size() == 0

    def test_get_raises_on_structural_failure(
        self, cache: DiskCache, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """GIVEN the internal cache raises during get,
        WHEN we call get,
        THEN the exception propagates. get() is the one place where the
        wrapper re-raises so the worker can surface the failure.

        This documents the intended contract: get() is NOT silent.
        """

        def boom(*a, **kw):
            raise RuntimeError("structural")

        monkeypatch.setattr(cache._cache, "get", boom)
        with pytest.raises(RuntimeError, match="structural"):
            cache.get("k")

    def test_close_is_idempotent(self, cache: DiskCache) -> None:
        """GIVEN a cache,
        WHEN we close it twice,
        THEN no exception escapes.
        """
        cache.close()
        cache.close()


# ---------------------------------------------------------------------------
# Concurrency smoke — transaction path
# ---------------------------------------------------------------------------


class TestConcurrencySmoke:
    """A single smoke test for the transaction path. Not a stress test."""

    def test_concurrent_adds_on_same_key_yield_one_winner(self, cache: DiskCache) -> None:
        """GIVEN 10 sequential `add` calls on the same key,
        WHEN each call tries to set a distinct value,
        THEN exactly one call returns True and get returns that winner.

        A regression in first-write-wins under the transaction path would
        produce more than one True.
        """
        results = [cache.add("lock", f"worker-{i}") for i in range(10)]
        assert sum(results) == 1
        assert cache.get("lock") in {f"worker-{i}" for i in range(10)}


# ---------------------------------------------------------------------------
# Property-based — one invariant, covers the roundtrip
# ---------------------------------------------------------------------------


class TestPropertyBased:
    """One Hypothesis invariant. Cheap, high leverage."""

    @settings(max_examples=20, deadline=None)
    @given(
        pairs=st.lists(
            st.tuples(
                st.text(
                    alphabet=st.characters(whitelist_categories=("L", "N")),
                    min_size=1,
                    max_size=8,
                ),
                st.integers(min_value=-(10**6), max_value=10**6),
            ),
            min_size=1,
            max_size=10,
        )
    )
    def test_set_get_delete_roundtrip_invariant(
        self, pairs: list[tuple[str, int]], tmp_path: Path
    ) -> None:
        """GIVEN random key/value pairs,
        WHEN we set each pair, read each back, then delete each key,
        THEN each read equals the last value set for its key and size
        ends at exactly 0.
        """
        c = DiskCache(directory=tmp_path / "prop")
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

    def test_incr_atomic_counter(self, cache: DiskCache) -> None:
        """GIVEN an uninitialized counter key,
        WHEN incr is called repeatedly,
        THEN the value increments from the default value.
        """
        assert cache.incr("counter", delta=1, default=0) == 1
        assert cache.incr("counter", delta=2, default=0) == 3
        assert cache.get("counter") == 3
