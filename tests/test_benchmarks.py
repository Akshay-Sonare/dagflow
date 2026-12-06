"""Keep the benchmark script working, with tiny graphs."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

PATH = Path(__file__).parent.parent / "benchmarks" / "scheduler.py"


def _load() -> object:
    spec = importlib.util.spec_from_file_location("bench_scheduler", PATH)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["bench_scheduler"] = module
    spec.loader.exec_module(module)
    return module


def test_every_shape_runs_all_its_tasks() -> None:
    bench = _load()
    for shape, expected in [("chain", 20), ("fanout", 21), ("layers", 20)]:
        count, seconds = bench.bench(shape, 20)  # type: ignore[attr-defined]
        assert count == expected
        assert seconds >= 0


def test_main_prints_a_row_per_shape(capsys: pytest.CaptureFixture[str]) -> None:
    assert _load().main(["-n", "10"]) == 0  # type: ignore[attr-defined]
    out = capsys.readouterr().out
    assert all(shape in out for shape in ("chain", "fanout", "layers"))
