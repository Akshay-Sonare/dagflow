"""Tests for @task option validation."""

from __future__ import annotations

import pytest

from dagflow import RetryPolicy, task


def test_bare_string_tags_and_after_are_rejected() -> None:
    with pytest.raises(TypeError, match="tags= must be a list"):
        task(tags="etl")(lambda: 1)
    with pytest.raises(TypeError, match="after= must be a list"):
        task(after="extract")(lambda: 1)


def test_retry_on_accepts_a_single_exception_class() -> None:
    def fn() -> int:
        return 1

    assert task(retry_on=ValueError)(fn).retry.retry_on == (ValueError,)


@pytest.mark.parametrize("bad", [2.5, True, "3"])
def test_retry_policy_max_attempts_must_be_an_integer(bad: object) -> None:
    with pytest.raises(TypeError, match="max_attempts must be an integer"):
        RetryPolicy(max_attempts=bad)  # type: ignore[arg-type]


@pytest.mark.parametrize("retries", [1.5, "2", True, None])
def test_retries_must_be_an_integer(retries: object) -> None:
    with pytest.raises(TypeError, match="retries must be an integer"):
        task(retries=retries)(lambda: 1)  # type: ignore[call-overload]


def test_negative_retries_rejected() -> None:
    with pytest.raises(ValueError, match="retries must be >= 0"):
        task(retries=-1)(lambda: 1)


@pytest.mark.parametrize("timeout", [True, "5"])
def test_timeout_must_be_a_number(timeout: object) -> None:
    with pytest.raises(TypeError, match="timeout must be a number"):
        task(timeout=timeout, name="t")(lambda: 1)  # type: ignore[call-overload]
