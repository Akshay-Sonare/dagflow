import asyncio
import warnings
from collections.abc import Callable

import pytest

from dagflow import (
    CycleError,
    DuplicateTaskError,
    MissingInputError,
    RetryPolicy,
    UnknownTagError,
    UnknownTaskError,
    Workflow,
    task,
)


def test_parameters_become_dependencies() -> None:
    wf = Workflow()

    @wf.task
    def raw() -> list[int]:
        return [3, 1, 2]

    @wf.task
    def ordered(raw: list[int]) -> list[int]:
        return sorted(raw)

    assert wf.dag().edges() == [("raw", "ordered")]
    assert wf.run()["ordered"] == [1, 2, 3]


def test_tasks_remain_plain_callables() -> None:
    @task
    def double(x: int) -> int:
        return x * 2

    assert double(21) == 42
    assert double.name == "double"


def test_after_adds_ordering_without_data() -> None:
    wf = Workflow()
    order: list[str] = []

    @wf.task
    def setup() -> None:
        order.append("setup")

    @wf.task(after=["setup"])
    def work() -> None:
        order.append("work")

    wf.run(max_concurrency=4)
    assert order == ["setup", "work"]


def test_after_accepts_task_objects() -> None:
    wf = Workflow()
    first = wf.task(name="first")(lambda: 1)
    wf.task(name="second", after=[first])(lambda: 2)
    assert wf.dag().edges() == [("first", "second")]


def test_duplicate_names_are_rejected() -> None:
    wf = Workflow()
    wf.task(name="a")(lambda: 1)
    with pytest.raises(DuplicateTaskError):
        wf.task(name="a")(lambda: 2)


def test_unknown_after_is_rejected() -> None:
    wf = Workflow()
    wf.task(name="a", after=["ghost"])(lambda: 1)
    with pytest.raises(UnknownTaskError, match="ghost"):
        wf.dag()


def test_cycles_are_rejected_before_running() -> None:
    wf = Workflow()
    ran: list[str] = []

    @wf.task
    def a(b: int) -> int:
        ran.append("a")
        return b

    @wf.task
    def b(a: int) -> int:
        ran.append("b")
        return a

    with pytest.raises(CycleError):
        wf.run()
    assert ran == []


def test_missing_params_are_reported() -> None:
    wf = Workflow()

    @wf.task
    def greet(name: str, punctuation: str = "!") -> str:
        return f"hi {name}{punctuation}"

    assert wf.required_params() == {"name": ["greet"]}
    with pytest.raises(MissingInputError, match="name"):
        wf.run()
    assert wf.run({"name": "Ada"})["greet"] == "hi Ada!"


def test_targets_run_only_the_needed_subgraph() -> None:
    wf = Workflow()
    ran: list[str] = []

    @wf.task
    def base() -> int:
        ran.append("base")
        return 1

    @wf.task
    def wanted(base: int) -> int:
        ran.append("wanted")
        return base + 1

    @wf.task
    def unrelated(needs_param: int) -> int:
        ran.append("unrelated")
        return needs_param

    # ``unrelated`` would fail validation, but it isn't part of the target subgraph.
    result = wf.run(targets=["wanted"])
    assert result["wanted"] == 2
    assert sorted(ran) == ["base", "wanted"]
    assert "unrelated" not in result


def test_plan_layers() -> None:
    wf = Workflow()
    wf.task(name="a")(lambda: 1)
    wf.task(name="b")(lambda: 1)

    @wf.task
    def c(a: int, b: int) -> int:
        return a + b

    assert wf.plan() == [["a", "b"], ["c"]]


def test_task_validation() -> None:
    def variadic(*args: int) -> None: ...

    def noop() -> None: ...

    with pytest.raises(TypeError, match="keyword"):
        task(variadic)
    with pytest.raises(ValueError, match="timeout"):
        task(timeout=0)(noop)
    with pytest.raises(ValueError, match="identifier"):
        task(name="not valid")(noop)


@pytest.mark.parametrize(
    ("attempt", "expected"),
    [(1, 0.5), (2, 1.0), (3, 2.0), (10, 5.0)],
)
def test_retry_policy_backoff(attempt: int, expected: float) -> None:
    policy = RetryPolicy(max_attempts=20, backoff=0.5, max_backoff=5.0)
    assert policy.delay(attempt) == expected


def test_retry_policy_jitter_shortens_delay_within_bounds() -> None:
    policy = RetryPolicy(max_attempts=5, backoff=1.0, jitter=0.5)
    delays = {policy.delay(2) for _ in range(50)}
    assert len(delays) > 1
    assert all(1.0 <= d <= 2.0 for d in delays)


def test_retry_policy_jitter_never_exceeds_max_backoff() -> None:
    policy = RetryPolicy(max_attempts=20, backoff=1.0, max_backoff=3.0, jitter=1.0)
    assert all(0 <= policy.delay(10) <= 3.0 for _ in range(50))


def test_retry_policy_rejects_bad_jitter() -> None:
    with pytest.raises(ValueError, match="jitter"):
        RetryPolicy(jitter=1.5)


def test_task_decorator_passes_jitter() -> None:
    def fn() -> None: ...

    assert task(retries=2, backoff=1.0, jitter=0.25)(fn).retry.jitter == 0.25


def test_retry_policy_filters_exceptions() -> None:
    policy = RetryPolicy(max_attempts=3, retry_on=(ConnectionError,))
    assert policy.should_retry(ConnectionError(), 1)
    assert not policy.should_retry(ValueError(), 1)
    assert not policy.should_retry(ConnectionError(), 3)


def _tagged_workflow() -> Workflow:
    wf = Workflow()
    wf.add(
        task(name="a", tags=["etl"])(lambda: 1),
        task(name="b", tags=["report"])(lambda a: a + 1),
        task(name="c", tags=["report", "etl"])(lambda: 9),
        task(name="d")(lambda: 0),
    )
    return wf


def test_run_filters_by_tag_and_pulls_in_dependencies() -> None:
    result = _tagged_workflow().run(tags=["report"])
    assert set(result.results) == {"a", "b", "c"}


def test_tags_combine_with_targets() -> None:
    result = _tagged_workflow().run(targets=["d"], tags=["report"])
    assert set(result.results) == {"a", "b", "c", "d"}


def test_unknown_tag_raises() -> None:
    with pytest.raises(UnknownTagError, match="missing"):
        _tagged_workflow().run(tags=["missing"])


def test_plan_filters_by_tag() -> None:
    assert _tagged_workflow().plan(tags=["etl"]) == [["a", "c"]]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_attempts": 0},
        {"backoff": -1.0},
        {"max_backoff": -1.0},
        {"multiplier": 0.5},
        {"jitter": 1.5},
        {"jitter": -0.1},
    ],
)
def test_retry_policy_rejects_invalid_values(kwargs: dict[str, float]) -> None:
    with pytest.raises(ValueError, match="must"):
        RetryPolicy(**kwargs)  # type: ignore[arg-type]


def test_workflow_behaves_like_a_task_container() -> None:
    wf = Workflow("demo")

    @wf.task
    def one() -> int:
        return 1

    assert len(wf) == 1
    assert "one" in wf
    assert "two" not in wf
    assert wf["one"] is one
    assert list(wf) == [one]
    assert "one" in wf.tasks
    with pytest.raises(UnknownTaskError):
        wf["two"]
    with pytest.raises(TypeError):
        wf.tasks["x"] = one  # type: ignore[index]


def test_unknown_task_suggests_close_name() -> None:
    wf = Workflow("w")

    @wf.task
    def revenue() -> int:
        return 1

    with pytest.raises(UnknownTaskError, match="Did you mean 'revenue'"):
        wf.validate(targets=["revenu"])
    with pytest.raises(UnknownTaskError) as info:
        wf["zzzz"]
    assert "Did you mean" not in str(info.value)


def test_missing_input_suggests_task_or_param() -> None:
    wf = Workflow("w")

    @wf.task
    def orders() -> int:
        return 1

    @wf.task
    def total(order: int, regoin: str) -> int:
        return order

    with pytest.raises(MissingInputError, match=r"'order' -> 'orders'.*'regoin' -> 'region'"):
        wf.validate(params={"region": "eu"})


def test_run_inside_running_loop_points_to_arun() -> None:
    wf = Workflow("w")

    @wf.task
    def one() -> int:
        return 1

    async def main() -> None:
        with warnings.catch_warnings():
            warnings.simplefilter("error")  # an un-awaited coroutine would raise here
            with pytest.raises(RuntimeError, match="arun"):
                wf.run()
        assert (await wf.arun())["one"] == 1

    asyncio.run(main())


def test_validate_checks_pools_only_when_given() -> None:
    wf = Workflow("pooled")

    @wf.task(pool="api")
    def fetch() -> int:
        return 1

    wf.validate()  # pools unknown: not checked
    wf.validate(pools=["api"])
    with pytest.raises(ValueError, match="pool 'api'"):
        wf.validate(pools=[])


def test_unused_params_ignores_task_names_and_known_inputs() -> None:
    wf = Workflow("w")

    @wf.task
    def a(region: str = "EU") -> str:
        return region

    @wf.task
    def b(a: str, limit: int = 1) -> str:
        return a

    assert wf.unused_params(["region", "limit", "a", "regoin"]) == ["a", "regoin"]


def test_workflow_name_must_be_a_string() -> None:
    @task
    def a() -> int:
        return 1

    with pytest.raises(TypeError, match=r"wf\.add"):
        Workflow([a])  # type: ignore[arg-type]


@pytest.mark.parametrize("bad", [float("nan"), -1.0])
def test_task_timeout_rejects_nan_and_negative(bad: float) -> None:
    def noop() -> None: ...

    with pytest.raises(ValueError, match="timeout"):
        task(timeout=bad)(noop)


@pytest.mark.parametrize(
    "policy",
    [
        lambda nan: RetryPolicy(backoff=nan),
        lambda nan: RetryPolicy(max_backoff=nan),
        lambda nan: RetryPolicy(multiplier=nan),
    ],
)
def test_retry_policy_rejects_nan(policy: Callable[[float], RetryPolicy]) -> None:
    with pytest.raises(ValueError, match=r"backoff|multiplier"):
        policy(float("nan"))


def test_run_timeout_rejects_nan() -> None:
    wf = Workflow()

    @wf.task
    def one() -> int:
        return 1

    with pytest.raises(ValueError, match="timeout"):
        wf.run(timeout=float("nan"))


def test_add_is_atomic_when_a_duplicate_is_in_the_batch() -> None:
    @task
    def a() -> int:
        return 1

    @task
    def b() -> int:
        return 2

    wf = Workflow("x")
    wf.add(a)
    with pytest.raises(DuplicateTaskError):
        wf.add(b, a)
    assert list(wf.tasks) == ["a"]
    with pytest.raises(DuplicateTaskError):
        wf.add(b, b)
    assert list(wf.tasks) == ["a"]


def test_add_rejects_undecorated_functions_with_a_hint() -> None:
    def plain() -> int:
        return 1

    wf = Workflow("x")
    with pytest.raises(TypeError, match="decorate it with @task"):
        wf.add(plain)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="expects Task objects"):
        wf.add(42)  # type: ignore[arg-type]
    assert len(wf) == 0
