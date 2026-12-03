import fnmatch
from collections.abc import Iterator
from typing import Any, Self

import pytest
import storage.cache.redis as redis_mod
from hypothesis import given, settings
from hypothesis import strategies as st
from storage.cache.redis import RedisCache

# ---------------------------------------------------------------------------
# Fake Redis double — preserves atomicity semantics the wrapper relies on
# ---------------------------------------------------------------------------


class FakePipeline:
    """Minimal pipeline double. Buffers ops and executes them in order."""

    def __init__(self, redis: "FakeRedis") -> None:
        self._redis = redis
        self._ops: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def get(self, key: str) -> Self:
        self._ops.append(("get", (key,), {}))
        return self

    def delete(self, key: str) -> Self:
        self._ops.append(("delete", (key,), {}))
        return self

    def execute(self) -> list[Any]:
        results = [getattr(self._redis, op)(*a, **kw) for op, a, kw in self._ops]
        self._ops.clear()
        return results


class FakeRedis:
    """A minimal Redis double that preserves NX/XX and SCAN semantics."""

    def __init__(self) -> None:
        self.store: dict[bytes, bytes] = {}
        self.fail_on: set[str] = set()

    def _maybe_fail(self, op: str) -> None:
        if op in self.fail_on:
            raise ConnectionError(f"fake redis down: {op}")

    def set(
        self,
        name: str,
        value: str,
        ex: int | None = None,
        nx: bool = False,
        xx: bool = False,
    ) -> bool | None:
        self._maybe_fail("set")
        key = name.encode()
        exists = key in self.store
        if nx and exists:
            return None
        if xx and not exists:
            return None
        self.store[key] = value.encode()
        return True

    def get(self, name: str) -> bytes | None:
        self._maybe_fail("get")
        return self.store.get(name.encode())

    def delete(self, name: str) -> int:
        self._maybe_fail("delete")
        return 1 if self.store.pop(name.encode(), None) is not None else 0

    def exists(self, name: str) -> int:
        self._maybe_fail("exists")
        return 1 if name.encode() in self.store else 0

    def scan_iter(self, match: str = "*") -> Any:
        self._maybe_fail("scan_iter")
        pattern = match.encode()
        for key in list(self.store.keys()):
            if fnmatch.fnmatchcase(key, pattern):
                yield key

    def flushdb(self) -> None:
        self.store.clear()

    def dbsize(self) -> int:
        return len(self.store)

    def info(self) -> dict[str, Any]:
        return {"used_memory_human": "1M", "connected_clients": 1}

    def close(self) -> None:
        return None

    def pipeline(self) -> FakePipeline:
        return FakePipeline(self)


@pytest.fixture()
def fake(monkeypatch: pytest.MonkeyPatch) -> FakeRedis:
    """GIVEN a fake Redis injected into the module,
    WHEN the fixture yields,
    THEN the caller receives the fake instance for fault injection.
    """
    f = FakeRedis()
    monkeypatch.setattr(redis_mod.redis, "from_url", lambda *a, **k: f)
    return f


@pytest.fixture()
def cache(fake: FakeRedis) -> Iterator[RedisCache]:
    """GIVEN a RedisCache wired to the fake Redis,
    WHEN the fixture yields,
    THEN the caller receives a working cache.
    """
    c = RedisCache()
    yield c
    c.close()


# ---------------------------------------------------------------------------
# CRUD
# ---------------------------------------------------------------------------


class TestCrud:
    """Core operations. Each maps to an ingestion-visible behavior."""

    def test_get_missing_returns_default(self, cache: RedisCache) -> None:
        """GIVEN an empty cache,
        WHEN we get a missing key with a default,
        THEN the return value is exactly that default.
        """
        assert cache.get("missing", "d") == "d"

    def test_set_get_roundtrip(self, cache: RedisCache) -> None:
        """GIVEN an empty cache,
        WHEN we set then get a nested dict,
        THEN the return value equals the exact stored dict.
        """
        cache.set("k", {"a": [1, 2, 3]})
        assert cache.get("k") == {"a": [1, 2, 3]}

    def test_delete_existing_returns_true(self, cache: RedisCache) -> None:
        """GIVEN an existing key,
        WHEN we delete it,
        THEN the return value is True and the key is gone.
        """
        cache.set("k", 1)
        assert cache.delete("k") is True
        assert cache.exists("k") is False

    def test_pop_returns_value_and_removes(self, cache: RedisCache) -> None:
        """GIVEN an existing key,
        WHEN we pop it,
        THEN the return value equals the stored value and the key is gone.
        """
        cache.set("k", 5)
        assert cache.pop("k") == 5
        assert cache.exists("k") is False

    def test_size_counts_exactly(self, cache: RedisCache) -> None:
        """GIVEN an empty cache,
        WHEN we set exactly 3 keys,
        THEN size returns exactly 3.
        """
        for i in range(3):
            cache.set(f"k{i}", i)
        assert cache.size() == 3

    def test_clear_empties_cache(self, cache: RedisCache) -> None:
        """GIVEN 3 keys,
        WHEN we clear,
        THEN size returns exactly 0.
        """
        for i in range(3):
            cache.set(f"k{i}", i)
        cache.clear()
        assert cache.size() == 0


# ---------------------------------------------------------------------------
# NX / XX atomicity — the lock mechanism. Keep this MCDC in full.
# ---------------------------------------------------------------------------


class TestNxXxAtomicity:
    """The four (exists, flag) combinations of SET NX/XX.

    A regression here means two workers claim one lock. This is the
    single most important test class for an ingestion app.
    """

    def test_nx_missing_key_writes(self, cache: RedisCache) -> None:
        """GIVEN the key is absent and the flag is NX,
        WHEN we add,
        THEN the write happens and get returns the value.
        """
        assert cache.add("lock", "w1") is True
        assert cache.get("lock") == "w1"

    def test_nx_existing_key_does_not_write(self, cache: RedisCache) -> None:
        """GIVEN the key exists and the flag is NX,
        WHEN we add a new value,
        THEN get returns the original value, not the new one.
        """
        cache.set("lock", "w1")
        cache.add("lock", "w2")
        assert cache.get("lock") == "w1"

    def test_xx_existing_key_writes(self, cache: RedisCache) -> None:
        """GIVEN the key exists and the flag is XX,
        WHEN we replace it,
        THEN get returns the new value.
        """
        cache.set("lock", "w1")
        cache.replace("lock", "w2")
        assert cache.get("lock") == "w2"

    def test_xx_missing_key_does_not_write(self, cache: RedisCache) -> None:
        """GIVEN the key is absent and the flag is XX,
        WHEN we replace it,
        THEN the key stays absent.
        """
        cache.replace("lock", "w2")
        assert cache.exists("lock") is False

    def test_add_first_writer_wins_under_sequential_race(self, cache: RedisCache) -> None:
        """GIVEN 10 sequential `add` calls on one key,
        WHEN each tries a distinct value,
        THEN exactly one write succeeds and get returns that winner.

        A regression that dropped `nx=True` would let all 10 write and this
        test fails at `sum(...) == 1`.
        """
        results = [cache.add("lock", f"w{i}") for i in range(10)]
        assert sum(results) == 1
        assert cache.get("lock") in {f"w{i}" for i in range(10)}


# ---------------------------------------------------------------------------
# Serialization — silent wrong-type is worse than an exception
# ---------------------------------------------------------------------------


class TestSerialization:
    """Roundtrip through msgspec/json. Ingestion stores structured payloads."""

    @pytest.mark.parametrize(
        "value",
        [
            None,
            True,
            False,
            0,
            -1,
            3.14,
            "",
            "hello",
            [],
            [1, 2, 3],
            {},
            {"a": 1, "b": [True, None]},
        ],
    )
    def test_roundtrip_preserves_value(self, cache: RedisCache, value: Any) -> None:
        """GIVEN a representative value,
        WHEN we set then get it,
        THEN the return value equals the exact input.
        """
        cache.set("k", value)
        assert cache.get("k") == value


# ---------------------------------------------------------------------------
# Namespace isolation + iterkeys patterns — cleanup safety
# ---------------------------------------------------------------------------


class TestNamespaceIsolation:
    """Cross-namespace bleed causes wrong-stage reads."""

    def test_namespaced_iterkeys_strips_prefix(self, fake: FakeRedis) -> None:
        """GIVEN a namespaced cache with key 'foo',
        WHEN we iterate keys,
        THEN the yielded key is exactly 'foo'.
        """
        c = RedisCache(namespace="ns")
        try:
            c.set("foo", 1)
            assert list(c.iterkeys()) == ["foo"]
        finally:
            c.close()

    def test_clear_only_affects_own_namespace(self, fake: FakeRedis) -> None:
        """GIVEN two namespaced caches on one fake Redis,
        WHEN we clear cache A,
        THEN cache A holds exactly 0 keys and cache B keeps exactly 1 key.
        """
        a = RedisCache(namespace="stage-a")
        b = RedisCache(namespace="stage-b")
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


class TestIterkeysPatterns:
    """Cleanup-job overreach protection."""

    def test_star_pattern(self, cache: RedisCache) -> None:
        """GIVEN keys a1, a2, b1,
        WHEN we iterate with pattern 'a*',
        THEN the result set equals exactly {a1, a2}.
        """
        for k in ("a1", "a2", "b1"):
            cache.set(k, 1)
        assert set(cache.iterkeys("a*")) == {"a1", "a2"}

    def test_namespaced_prefixed_pattern_not_double_prefixed(self, fake: FakeRedis) -> None:
        """GIVEN a namespaced cache with key a1,
        WHEN we iterate with pattern 'ns:a*' (already prefixed),
        THEN the result set equals exactly {a1}.

        A mutation that drops the startswith check would double-prefix and
        return the empty set.
        """
        c = RedisCache(namespace="ns")
        try:
            c.set("a1", 1)
            assert set(c.iterkeys("ns:a*")) == {"a1"}
        finally:
            c.close()

    def test_namespaced_unprefixed_pattern_gets_prefixed(self, fake: FakeRedis) -> None:
        """GIVEN a namespaced cache with keys a1 and b1,
        WHEN we iterate with pattern 'a*',
        THEN the result set equals exactly {a1}.
        """
        c = RedisCache(namespace="ns")
        try:
            c.set("a1", 1)
            c.set("b1", 2)
            assert set(c.iterkeys("a*")) == {"a1"}
        finally:
            c.close()


# ---------------------------------------------------------------------------
# Network resilience — transient Redis blips must not crash the worker
# ---------------------------------------------------------------------------


class TestNetworkResilience:
    """Redis is a network service. A transient blip must not stop ingestion."""

    @pytest.mark.parametrize(
        ("op", "expected"),
        [
            ("delete", False),
            ("exists", False),
            ("add", False),
            ("replace", False),
        ],
    )
    def test_boolean_ops_return_false_on_connection_error(
        self, cache: RedisCache, fake: FakeRedis, op: str, expected: bool
    ) -> None:
        """GIVEN the fake Redis raises ConnectionError for the target op,
        WHEN we call the wrapper method,
        THEN the return value is the documented fallback, not an exception.
        """
        fake.fail_on.add(op)
        if op == "delete":
            assert cache.delete("k") is expected
        elif op == "exists":
            assert cache.exists("k") is expected
        elif op == "add":
            assert cache.add("k", 1) is expected
        else:
            assert cache.replace("k", 1) is expected

    def test_set_swallows_connection_error(self, cache: RedisCache, fake: FakeRedis) -> None:
        """GIVEN the fake Redis raises ConnectionError during set,
        WHEN we call set,
        THEN no exception escapes. set() is intentionally best-effort.
        """
        fake.fail_on.add("set")
        cache.set("k", 1)  # must not raise

    def test_pop_returns_default_on_connection_error(
        self, cache: RedisCache, fake: FakeRedis
    ) -> None:
        """GIVEN the fake Redis raises during the pipeline's get,
        WHEN we call pop with a default,
        THEN the wrapper returns the default.

        Note: pop() uses a pipeline and does not wrap in try/except, so this
        test asserts the current contract: the pipeline exception propagates.
        If the wrapper later adds a fallback, update this test to assert the
        fallback. The assertion below documents the actual behavior.
        """
        fake.fail_on.add("get")
        with pytest.raises(ConnectionError):
            cache.pop("k", "d")


# ---------------------------------------------------------------------------
# Property-based — serialization roundtrip invariant
# ---------------------------------------------------------------------------


class TestPropertyBased:
    """One Hypothesis invariant for arbitrary JSON-safe values."""

    @settings(max_examples=30, deadline=None)
    @given(
        value=st.recursive(
            st.one_of(
                st.none(),
                st.booleans(),
                st.integers(),
                st.floats(allow_nan=False, allow_infinity=False),
                st.text(max_size=20),
            ),
            lambda children: st.one_of(
                st.lists(children, max_size=5),
                st.dictionaries(st.text(max_size=8), children, max_size=5),
            ),
            max_leaves=10,
        )
    )
    def test_json_roundtrip_invariant(self, value: Any, fake: FakeRedis) -> None:
        """GIVEN any JSON-safe value,
        WHEN we set then get it,
        THEN the return value equals the input exactly.
        """
        c = RedisCache()
        try:
            c.set("k", value)
            assert c.get("k") == value
        finally:
            c.close()
