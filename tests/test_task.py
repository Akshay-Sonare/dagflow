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
