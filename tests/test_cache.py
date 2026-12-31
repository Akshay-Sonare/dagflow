import sqlite3
from dataclasses import dataclass
from pathlib import Path

import pytest

from dagflow import MISSING, Cache, MemoryCache, SQLiteCache, Workflow, cache_key, task


@task
def add(a: int, b: int) -> int:
    return a + b


@dataclass
class Point:
    x: int
    y: int


def test_backends_satisfy_the_protocol(tmp_path: Path) -> None:
    assert isinstance(MemoryCache(), Cache)
    with SQLiteCache(tmp_path / "c.db") as cache:
        assert isinstance(cache, Cache)


def test_memory_cache_roundtrip() -> None:
    cache = MemoryCache()
    assert cache.get("k") is MISSING
    cache.set("k", None)
    assert cache.get("k") is None


def test_sqlite_cache_persists_across_instances(tmp_path: Path) -> None:
    path = tmp_path / "results.db"
    with SQLiteCache(path) as cache:
        cache.set("k", {"rows": [1, 2, 3]})
    with SQLiteCache(path) as cache:
        assert cache.get("k") == {"rows": [1, 2, 3]}
        assert len(cache) == 1
        cache.clear()
        assert cache.get("k") is MISSING


def test_sqlite_cache_ttl(tmp_path: Path) -> None:
    with SQLiteCache(tmp_path / "c.db", ttl=-1) as cache:
        cache.set("k", 1)
        assert cache.get("k") is MISSING


def test_workflow_uses_sqlite_cache_between_runs(tmp_path: Path) -> None:
    calls = 0
    wf = Workflow()

    @wf.task(cache=True)
    def expensive() -> str:
        nonlocal calls
        calls += 1
        return "result"

    for _ in range(3):
        with SQLiteCache(tmp_path / "c.db") as cache:
            assert wf.run(cache=cache)["expensive"] == "result"
    assert calls == 1


def test_key_is_stable_and_order_independent() -> None:
    assert cache_key(add, {"a": 1, "b": 2}) == cache_key(add, {"b": 2, "a": 1})
    assert cache_key(add, {"a": 1, "b": 2}) != cache_key(add, {"a": 2, "b": 1})


@pytest.mark.parametrize(
    ("first", "second"),
    [
        ({1, 2, 3}, {3, 2, 1}),
        (frozenset("ab"), frozenset("ba")),
        (Point(1, 2), Point(1, 2)),
        (b"\x00\x01", b"\x00\x01"),
    ],
)
def test_key_canonicalises_values(first: object, second: object) -> None:
    assert cache_key(add, {"a": first}) == cache_key(add, {"a": second})


def test_key_changes_when_code_changes() -> None:
    @task(name="f")
    def v1() -> int:
        return 1

    @task(name="f")
    def v2() -> int:
        return 2

    assert cache_key(v1, {}) != cache_key(v2, {})


def test_key_is_stable_across_separately_compiled_code() -> None:
    # Nested code objects (here a comprehension) must not leak memory addresses
    # into the key, or results cached by one process are never hit by the next.
    source = "def f(xs):\n    return [x * 2 for x in xs if (lambda: x)()]\n"
    keys = set()
    for _ in range(2):
        namespace: dict[str, object] = {}
        exec(compile(source, "<test>", "exec"), namespace)
        keys.add(cache_key(task(namespace["f"]), {"xs": [1]}))  # type: ignore[call-overload]
    assert len(keys) == 1


def test_unhashable_inputs_disable_caching() -> None:
    assert cache_key(add, {"a": lambda: None}) is None


def test_memory_cache_evicts_least_recently_used() -> None:
    cache = MemoryCache(max_size=2)
    cache.set("a", 1)
    cache.set("b", 2)
    assert cache.get("a") == 1  # touching "a" makes "b" the eviction candidate
    cache.set("c", 3)
    assert cache.get("b") is MISSING
    assert cache.get("a") == 1
    assert cache.get("c") == 3
    assert len(cache) == 2


def test_memory_cache_ttl_expires_entries(monkeypatch: pytest.MonkeyPatch) -> None:
    now = [100.0]
    monkeypatch.setattr("dagflow.cache.time.monotonic", lambda: now[0])
    cache = MemoryCache(ttl=10)
    cache.set("k", "v")
    now[0] += 9
    assert cache.get("k") == "v"
    now[0] += 2
    assert cache.get("k") is MISSING
    assert len(cache) == 0


def test_memory_cache_clear_and_validation() -> None:
    cache = MemoryCache()
    cache.set("k", 1)
    cache.clear()
    assert len(cache) == 0
    with pytest.raises(ValueError, match="ttl"):
        MemoryCache(ttl=0)
    with pytest.raises(ValueError, match="max_size"):
        MemoryCache(max_size=0)


def test_changed_parameter_default_invalidates_cache() -> None:
    """A default lives outside the bytecode, so it must be part of the cache key."""
    calls: list[int] = []

    def build(default: int) -> Workflow:
        wf = Workflow("defaults")

        def f(n: int = default) -> int:
            calls.append(n)
            return n

        wf.task(cache=True)(f)
        return wf

    cache = MemoryCache()
    assert build(5).run(cache=cache)["f"] == 5
    assert build(10).run(cache=cache)["f"] == 10
    assert build(10).run(cache=cache)["f"] == 10  # unchanged default still hits
    assert calls == [5, 10]


def test_refresh_recomputes_but_stores_fresh_result() -> None:
    wf = Workflow("r")
    calls = []

    @wf.task(cache=True)
    def a() -> int:
        calls.append(1)
        return len(calls)

    cache = MemoryCache()
    assert wf.run(cache=cache)["a"] == 1
    assert wf.run(cache=cache)["a"] == 1  # served from cache
    refreshed = wf.run(cache=cache, refresh=True)
    assert refreshed["a"] == 2
    assert len(calls) == 2
    assert refreshed.cache_stats()["hits"] == 0
    assert wf.run(cache=cache)["a"] == 2  # the refreshed value was written back


def test_memory_cache_shares_mutable_values_by_default() -> None:
    cache = MemoryCache()
    value: list[int] = []
    cache.set("k", value)
    cache.get("k").append(1)
    assert value == [1]


def test_memory_cache_copy_isolates_stored_values() -> None:
    cache = MemoryCache(copy=True)
    value: list[int] = [0]
    cache.set("k", value)
    value.append(1)  # mutating the original after set doesn't change the entry
    cache.get("k").append(2)  # nor does mutating what a hit returned
    assert cache.get("k") == [0]


def test_memory_cache_copy_stops_downstream_mutation_poisoning_later_runs() -> None:
    wf = Workflow("mutate")

    @wf.task(cache=True)
    def items() -> list[int]:
        return []

    @wf.task
    def appender(items: list[int]) -> list[int]:
        items.append(1)
        return items

    cache = MemoryCache(copy=True)
    wf.run(cache=cache)
    assert wf.run(cache=cache)["appender"] == [1]


def test_sqlite_cache_closes_connection_when_file_is_not_a_database(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    opened: list[sqlite3.Connection] = []
    real_connect = sqlite3.connect

    def spy(*args: object, **kwargs: object) -> sqlite3.Connection:
        conn: sqlite3.Connection = real_connect(*args, **kwargs)  # type: ignore[call-overload]
        opened.append(conn)
        return conn

    monkeypatch.setattr(sqlite3, "connect", spy)
    junk = tmp_path / "junk.db"
    junk.write_text("not a database" * 100)
    with pytest.raises(sqlite3.DatabaseError):
        SQLiteCache(junk)
    assert len(opened) == 1
    with pytest.raises(sqlite3.ProgrammingError):  # closed connection
        opened[0].execute("SELECT 1")
