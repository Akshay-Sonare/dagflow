"""Exception hierarchy for dagflow.

Every error raised by the library derives from :class:`DagflowError`, so callers
can catch the whole family with a single ``except`` clause.
"""

from __future__ import annotations

import difflib
from collections.abc import Iterable, Mapping, Sequence


def _did_you_mean(name: str, candidates: Iterable[str]) -> str:
    """`` Did you mean 'x'?`` for the closest candidate, or an empty string."""
    close = difflib.get_close_matches(name, list(candidates), n=1)
    return f" Did you mean {close[0]!r}?" if close else ""


class DagflowError(Exception):
    """Base class for all dagflow errors."""


class DuplicateTaskError(DagflowError):
    """A task with the same name is already registered in the workflow."""

    def __init__(self, name: str) -> None:
        super().__init__(f"task {name!r} is already registered")
        self.name = name


class UnknownTaskError(DagflowError):
    """A task name was referenced that does not exist in the workflow."""

    def __init__(
        self,
        name: str,
        referenced_by: str | None = None,
        candidates: Iterable[str] = (),
    ) -> None:
        suffix = f" (referenced by {referenced_by!r})" if referenced_by else ""
        super().__init__(f"unknown task {name!r}{suffix}." + _did_you_mean(name, candidates))
        self.name = name
        self.referenced_by = referenced_by


class UnknownTagError(DagflowError):
    """A tag filter matched no task in the workflow."""

    def __init__(self, tags: Sequence[str]) -> None:
        self.tags = list(tags)
        super().__init__("no task has any of the tags: " + ", ".join(self.tags))


class CycleError(DagflowError):
    """The dependency graph contains a cycle and cannot be scheduled."""

    def __init__(self, cycle: Sequence[str]) -> None:
        self.cycle = list(cycle)
        super().__init__("dependency cycle detected: " + " -> ".join(self.cycle))


class MissingInputError(DagflowError):
    """A task parameter is neither an upstream task nor a supplied run parameter."""

    def __init__(self, task: str, inputs: Sequence[str], candidates: Iterable[str] = ()) -> None:
        self.task = task
        self.inputs = list(inputs)
        known = list(candidates)
        hints = [
            f"{i!r} -> {close[0]!r}"
            for i in self.inputs
            if (close := difflib.get_close_matches(i, known, n=1))
        ]
        super().__init__(
            f"task {task!r} needs inputs that are neither tasks nor params: "
            + ", ".join(self.inputs)
            + (f" (did you mean {', '.join(hints)}?)" if hints else "")
        )


class TaskTimeoutError(DagflowError, TimeoutError):
    """A task attempt exceeded its configured timeout."""

    def __init__(self, task: str, timeout: float) -> None:
        super().__init__(f"task {task!r} timed out after {timeout:g}s")
        self.task = task
        self.timeout = timeout


class TaskFailedError(DagflowError):
    """Raised when reading the value of a task that did not succeed."""

    def __init__(self, task: str, state: str, cause: BaseException | None = None) -> None:
        detail = f": {type(cause).__name__}: {cause}" if cause else ""
        super().__init__(f"task {task!r} has no value (state={state}){detail}")
        self.task = task
        self.state = state
        self.__cause__ = cause


class RunFailedError(DagflowError):
    """Raised by ``RunResult.raise_for_failures()`` when a run had failed or cancelled tasks."""

    def __init__(self, failures: Mapping[str, BaseException | None]) -> None:
        self.failures = dict(failures)
        shown = [
            f"{name}: {type(e).__name__}: {e}" if e else f"{name}: cancelled"
            for name, e in list(self.failures.items())[:3]
        ]
        more = f" (+{len(self.failures) - 3} more)" if len(self.failures) > 3 else ""
        super().__init__(
            f"{len(self.failures)} task(s) did not succeed: " + "; ".join(shown) + more
        )
        self.__cause__ = next((e for e in self.failures.values() if e is not None), None)


class Skip(DagflowError):
    """Raise from a task to skip it on purpose (e.g. nothing to do for these params).

    The task ends ``SKIPPED`` without retries, its descendants are skipped too, and the
    run still counts as successful as long as nothing failed.
    """

    def __init__(self, reason: str = "") -> None:
        super().__init__(reason or "skipped")
        self.reason = reason


class MapError(DagflowError):
    """Some items of a mapped task (``@task(map=...)``) failed after their retries."""

    def __init__(self, task: str, total: int, failures: Mapping[int, BaseException]) -> None:
        self.task = task
        self.total = total
        self.failures = dict(sorted(failures.items()))
        shown = [f"[{i}] {type(e).__name__}: {e}" for i, e in list(self.failures.items())[:3]]
        more = f" (+{len(self.failures) - 3} more)" if len(self.failures) > 3 else ""
        super().__init__(
            f"{len(self.failures)} of {total} items of {task!r} failed: " + "; ".join(shown) + more
        )
