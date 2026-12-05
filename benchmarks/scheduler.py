"""Measure scheduler overhead: how many no-op tasks per second dagflow can run.

    python benchmarks/scheduler.py            # default sizes
    python benchmarks/scheduler.py -n 5000    # bigger graphs

Three shapes stress different paths: a long ``chain`` (one task ready at a time), a wide
``fanout`` (everything ready at once, bounded by ``max_concurrency``) and a ``layers``
grid where every task depends on every task of the previous layer.
"""

from __future__ import annotations

import argparse
import time
from collections.abc import Callable

from dagflow import Task, Workflow
from dagflow.task import task


def _noop(name: str, after: list[str]) -> Task:
    def fn() -> int:
        return 0

    return task(name=name, after=after)(fn)


def chain(n: int) -> Workflow:
    wf = Workflow("chain")
    wf.add(*(_noop(f"t{i}", [f"t{i - 1}"] if i else []) for i in range(n)))
    return wf


def fanout(n: int) -> Workflow:
    wf = Workflow("fanout")
    wf.add(_noop("root", []), *(_noop(f"t{i}", ["root"]) for i in range(n)))
    return wf


def layers(n: int, width: int = 10) -> Workflow:
    wf = Workflow("layers")
    depth = max(1, n // width)
    for layer in range(depth):
        prev = [f"t{layer - 1}_{j}" for j in range(width)] if layer else []
        wf.add(*(_noop(f"t{layer}_{i}", prev) for i in range(width)))
    return wf


SHAPES: dict[str, Callable[[int], Workflow]] = {"chain": chain, "fanout": fanout, "layers": layers}


def bench(shape: str, n: int, jobs: int = 8) -> tuple[int, float]:
    """Run one shape and return ``(tasks_run, seconds)``."""
    wf = SHAPES[shape](n)
    started = time.perf_counter()
    result = wf.run(max_concurrency=jobs)
    elapsed = time.perf_counter() - started
    result.raise_for_failures()
    return len(result.results), elapsed


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument("-n", type=int, default=1000, help="approximate tasks per shape")
    parser.add_argument("-j", "--jobs", type=int, default=8, help="max_concurrency")
    args = parser.parse_args(argv)
    print(f"{'shape':<8} {'tasks':>6} {'seconds':>9} {'tasks/s':>9}")
    for shape in SHAPES:
        count, seconds = bench(shape, args.n, args.jobs)
        print(f"{shape:<8} {count:>6} {seconds:>9.3f} {count / seconds:>9.0f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
