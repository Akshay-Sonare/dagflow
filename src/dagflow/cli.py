"""Command-line interface: ``dagflow run | graph | plan | ui <file.py:workflow>``."""

from __future__ import annotations

import argparse
import difflib
import importlib
import importlib.util
import json
import os
import sqlite3
import sys
import sysconfig
import webbrowser
from datetime import datetime
from pathlib import Path
from typing import Any, ClassVar, TextIO

from dagflow import __version__
from dagflow.cache import SQLiteCache
from dagflow.errors import DagflowError, UnknownTaskError
from dagflow.events import Event, EventType, Listener
from dagflow.executor import RunResult, TaskState
from dagflow.server import (
    Dashboard,
    DashboardServer,
    coerce_param,
    event_to_dict,
    is_loopback,
)
from dagflow.workflow import Workflow


def split_spec(spec: str) -> tuple[str, str]:
    """Split ``target[:name]`` into ``(target, name)``; ``name`` defaults to ``workflow``.

    Only a trailing ``:identifier`` counts, so Windows drive letters such as
    ``C:\\flows\\etl.py`` stay part of the path.
    """
    head, sep, tail = spec.rpartition(":")
    if sep and head and tail.isidentifier():
        return head, tail
    return spec, "workflow"


def load_workflow(spec: str) -> Workflow:
    """Resolve ``path/to/file.py:name`` or ``package.module:name`` to a Workflow."""
    target, attr = split_spec(spec)
    try:
        module = _import_target(target)
    except DagflowError:
        raise
    except Exception as exc:  # the user's module may fail in any way while importing
        raise DagflowError(f"cannot import {target}: {_describe_import_error(exc)}") from exc
    found = getattr(module, attr, None)
    if not isinstance(found, Workflow):
        raise DagflowError(f"{spec!r} does not name a Workflow (looked for {attr!r})")
    return found


def _describe_import_error(exc: Exception) -> str:
    """``Type: message`` plus ``(file, line N)`` for the innermost line of the user's own code."""
    text = f"{type(exc).__name__}: {exc}"
    if isinstance(exc, SyntaxError):
        return text  # the message already carries the file name and line number
    tb = exc.__traceback__
    where = None
    while tb is not None:
        filename = tb.tb_frame.f_code.co_filename
        if not _is_library_file(filename):
            where = (filename, tb.tb_lineno)
        tb = tb.tb_next
    return f"{text} ({where[0]}, line {where[1]})" if where else text


def _is_library_file(filename: str) -> bool:
    """True for the standard library, installed packages and dagflow itself."""
    if filename.startswith("<"):  # e.g. <frozen importlib._bootstrap>
        return True
    path = Path(filename).resolve()
    if "site-packages" in path.parts or "dist-packages" in path.parts:
        return True
    roots = (sysconfig.get_path("stdlib"), sysconfig.get_path("platstdlib"), Path(__file__).parent)
    return any(path.is_relative_to(Path(root).resolve()) for root in roots)


def _import_target(target: str) -> Any:
    if target.endswith(".py") or os.sep in target or (os.altsep and os.altsep in target):
        path = Path(target).resolve()
        if not path.is_file():
            raise DagflowError(f"no such file: {target}")
        module_name = f"_dagflow_user_{path.stem}"
        module_spec = importlib.util.spec_from_file_location(module_name, path)
        if module_spec is None or module_spec.loader is None:
            raise DagflowError(f"cannot import {target}")
        module = importlib.util.module_from_spec(module_spec)
        sys.modules[module_name] = module
        module_spec.loader.exec_module(module)
    else:
        module = importlib.import_module(target)
    return module


def parse_param(raw: str) -> tuple[str, Any]:
    """``key=value``; the value is parsed as JSON when possible, else kept as text."""
    key, sep, value = raw.partition("=")
    if not sep or not key.isidentifier():
        raise argparse.ArgumentTypeError(f"expected key=value, got {raw!r}")
    return key, coerce_param(value)


def parse_pool(raw: str) -> tuple[str, int]:
    """``name=limit`` with a positive integer limit."""
    name, sep, value = raw.partition("=")
    if not sep or not name:
        raise argparse.ArgumentTypeError(f"expected name=limit, got {raw!r}")
    try:
        limit = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"pool limit must be an integer, got {value!r}") from None
    if limit < 1:
        raise argparse.ArgumentTypeError(f"pool {name!r} limit must be >= 1, got {limit}")
    return name, limit


def run_params(args: argparse.Namespace) -> dict[str, Any]:
    """Params for a run: ``--params-file`` values first, then ``-p`` flags override them."""
    params: dict[str, Any] = {}
    path = getattr(args, "params_file", None)
    if path:
        try:
            loaded = json.loads(Path(path).read_text(encoding="utf-8"))
        except OSError as exc:
            raise DagflowError(f"cannot read params file {path}: {exc.strerror or exc}") from None
        except ValueError as exc:
            raise DagflowError(f"params file {path} is not valid JSON: {exc}") from None
        if not isinstance(loaded, dict):
            raise DagflowError(f"params file {path} must contain a JSON object")
        params.update(loaded)
    params.update(dict(args.param))
    return params


class ConsoleReporter:
    """Event listener that prints a live, optionally coloured progress log."""

    _STYLE: ClassVar[dict[EventType, tuple[str, str]]] = {
        EventType.TASK_STARTED: ("▶", "36"),
        EventType.TASK_RETRYING: ("↻", "33"),
        EventType.TASK_SUCCEEDED: ("✓", "32"),
        EventType.TASK_CACHED: ("●", "34"),
        EventType.TASK_FAILED: ("✗", "31"),
        EventType.TASK_SKIPPED: ("⊘", "90"),
        EventType.TASK_CANCELLED: ("■", "35"),
        EventType.TASK_MAPPED: ("⇉", "36"),
    }
    # Per-item progress of a mapped task is too chatty for a terminal; problems still show.
    _QUIET_ITEM_EVENTS: ClassVar[frozenset[EventType]] = frozenset(
        {EventType.TASK_STARTED, EventType.TASK_SUCCEEDED, EventType.TASK_CACHED}
    )

    def __init__(self, stream: TextIO | None = None, *, color: bool | None = None) -> None:
        stream = stream or sys.stderr
        self.stream = stream
        if color is None:
            color = stream.isatty() and "NO_COLOR" not in os.environ
        self.color = color

    def _paint(self, text: str, code: str) -> str:
        return f"\033[{code}m{text}\033[0m" if self.color else text

    def __call__(self, event: Event) -> None:
        if event.type is EventType.RUN_STARTED:
            self.stream.write(self._paint(f"running workflow {event.detail!r}\n", "1"))
            return
        if event.type is EventType.RUN_FINISHED:
            return
        if event.index is not None and event.type in self._QUIET_ITEM_EVENTS:
            return
        symbol, code = self._STYLE[event.type]
        label = event.task if event.index is None else f"{event.task}[{event.index}]"
        if event.type is EventType.TASK_MAPPED:
            label = f"{event.task} fans out over {event.items} items"
            parts = [f"  {self._paint(symbol, code)} {label}"]
            self.stream.write(" ".join(parts) + "\n")
            self.stream.flush()
            return
        parts = [f"  {self._paint(symbol, code)} {label}"]
        if event.type is EventType.TASK_STARTED and event.attempt > 1:
            parts.append(f"(attempt {event.attempt})")
        if event.duration is not None:
            parts.append(self._paint(f"{event.duration:.2f}s", "90"))
        if event.error is not None:
            parts.append(f"— {type(event.error).__name__}: {event.error}")
        if event.detail:
            parts.append(self._paint(f"[{event.detail}]", "90"))
        self.stream.write(" ".join(parts) + "\n")
        self.stream.flush()


class JsonLinesReporter:
    """Event listener that writes one JSON object per event (JSON Lines)."""

    def __init__(self, stream: TextIO) -> None:
        self.stream = stream

    def __call__(self, event: Event) -> None:
        self.stream.write(json.dumps(event_to_dict(event)) + "\n")
        self.stream.flush()


def _failure_lines(result: RunResult) -> list[str]:
    """One ``name: ErrorType: message`` line per failed task or mapped item.

    The live reporter shows these as they happen, but with ``-q`` or in a long log the
    reason a run failed would otherwise be missing from the final summary.
    """
    lines: list[str] = []
    for name, r in result.results.items():
        leaves = [(f"{name}[{i}]", item) for i, item in enumerate(r.items)] if r.items else []
        for label, leaf in leaves or [(name, r)]:
            if leaf.state is TaskState.FAILED and leaf.error is not None:
                lines.append(f"  {label}: {type(leaf.error).__name__}: {leaf.error}")
    return lines


def format_summary(result: RunResult) -> str:
    labels = {
        name: name if r.items is None else f"{name} ×{len(r.items)}"
        for name, r in result.results.items()
    }
    width = max((len(label) for label in labels.values()), default=4)
    lines = [f"{'task':<{width}}  {'state':<9}  {'tries':>5}  {'time':>7}"]
    for name, r in result.results.items():
        label = labels[name]
        lines.append(f"{label:<{width}}  {r.state:<9}  {r.attempts:>5}  {r.duration:>6.2f}s")
    failures = _failure_lines(result)
    if failures:
        lines.extend(["", "failures:", *failures])
    counts = {state: len(result.by_state(state)) for state in TaskState}
    tally = ", ".join(f"{n} {state}" for state, n in counts.items() if n)
    verdict = "succeeded" if result.ok else "FAILED"
    lines.append(f"\nworkflow {result.workflow!r} {verdict} in {result.duration:.2f}s ({tally})")
    stats = result.cache_stats()
    if stats["hit_rate"] is not None:
        rate = f"{stats['hit_rate']:.0%}"
        lines.append(f"cache: {stats['hits']} hit, {stats['misses']} miss ({rate})")
    path = result.critical_path()
    if len(path) > 1:
        lines.append("critical path: " + " -> ".join(path))
    return "\n".join(lines)


def _warn_unused_params(wf: Workflow, params: dict[str, Any]) -> None:
    """Warn about run params no task uses; a typo'd name would otherwise silently use defaults."""
    accepted = sorted({p for t in wf for p in t.inputs if p not in wf})
    for name in wf.unused_params(params):
        close = difflib.get_close_matches(name, accepted, n=1)
        hint = f" (did you mean {close[0]!r}?)" if close else ""
        print(f"warning: param {name!r} is not used by any task{hint}", file=sys.stderr)


def _selection(wf: Workflow, args: argparse.Namespace) -> tuple[list[str] | None, list[str] | None]:
    """Resolve ``-t/-T/-x`` into the ``(targets, tags)`` to hand to the workflow.

    ``-x`` removes the named tasks and everything downstream of them; with no
    ``-x`` the ``-t``/``-T`` values pass through untouched.
    """
    targets, tags = args.target or None, args.tag or None
    if not args.exclude:
        return targets, tags
    dag = wf.dag()
    dropped: set[str] = set()
    for name in args.exclude:
        if name not in wf:
            raise UnknownTaskError(name, candidates=list(wf.tasks))
        dropped |= {name, *dag.descendants(name)}
    chosen = wf.select(targets, tags)
    pool = set(dag.subgraph(chosen)) if chosen else set(dag)
    keep = [n for n in dag.topological_order() if n in pool and n not in dropped]
    if not keep:
        raise DagflowError("--exclude leaves no tasks to run")
    return keep, None


def _check_writable(flag: str, path: str | None) -> None:
    """Raise a clean error when ``path``'s directory is missing, so a long run isn't wasted."""
    if path and not Path(path).resolve().parent.is_dir():
        raise DagflowError(f"{flag}: directory does not exist for {path}")


def _cmd_run(args: argparse.Namespace) -> int:
    wf = load_workflow(args.workflow)
    targets, tags = _selection(wf, args)
    _warn_unused_params(wf, run_params(args))
    if args.dry_run:
        return _dry_run(wf, args)
    if args.events == "-" and args.json:
        raise DagflowError("--events - and --json both write to stdout; send events to a file")
    for flag, out in (("--output", args.output), ("--mermaid", args.mermaid)):
        _check_writable(flag, out)  # fail before the run, not after it has finished
    listeners: list[Listener] = [] if args.quiet else [ConsoleReporter()]
    events_file = None
    cache = None
    try:
        if args.events == "-":
            listeners.append(JsonLinesReporter(sys.stdout))
        elif args.events:
            events_file = open(args.events, "w", encoding="utf-8")  # noqa: SIM115
            listeners.append(JsonLinesReporter(events_file))
        # Opened inside the try so a bad --cache path can't leak the events file.
        cache = SQLiteCache(args.cache) if args.cache else None
        result = wf.run(
            run_params(args),
            targets=targets,
            tags=tags,
            max_concurrency=args.jobs,
            pools=dict(args.pool) or None,
            cache=cache,
            fail_fast=args.fail_fast,
            timeout=args.timeout,
            refresh=args.refresh,
            listeners=listeners,
        )
    finally:
        if cache is not None:
            cache.close()
        if events_file is not None:
            events_file.close()
    if args.output:
        Path(args.output).write_text(
            json.dumps(result.to_dict(), indent=2, default=repr) + "\n", encoding="utf-8"
        )
    if args.mermaid:
        Path(args.mermaid).write_text(wf.to_mermaid(result) + "\n", encoding="utf-8")
    if args.json:
        print(json.dumps(result.to_dict(), indent=2, default=repr))
    else:
        print(format_summary(result), file=sys.stderr)
    return 0 if result.ok else 1


def _stage(wf: Workflow, layer: list[str]) -> str:
    """Comma-separated task names, marking mapped tasks with what they fan out over."""
    return ", ".join(
        name if wf[name].map is None else f"{name} (map over {wf[name].map})" for name in layer
    )


def _dry_run(wf: Workflow, args: argparse.Namespace) -> int:
    """Validate against the given params and print the stages without running anything."""
    targets, tags = _selection(wf, args)
    wf.validate(run_params(args), targets=targets, tags=tags, pools=[name for name, _ in args.pool])
    for i, layer in enumerate(wf.plan(targets=targets, tags=tags), start=1):
        print(f"stage {i}: {_stage(wf, layer)}")
    print("\ndry run: validation passed, nothing was executed", file=sys.stderr)
    return 0


def _cmd_graph(args: argparse.Namespace) -> int:
    wf = load_workflow(args.workflow)
    dag = wf.dag()
    targets, tags = _selection(wf, args)
    selected = wf.select(targets, tags)
    if selected:
        dag = dag.subgraph(selected)
    print(dag.to_mermaid() if args.format == "mermaid" else dag.to_dot(wf.name))
    return 0


def _cmd_plan(args: argparse.Namespace) -> int:
    wf = load_workflow(args.workflow)
    targets, tags = _selection(wf, args)
    stages = wf.plan(targets=targets, tags=tags)
    required = wf.required_params()
    if args.json:
        doc = {
            "workflow": wf.name,
            "stages": [
                [
                    {
                        "name": name,
                        "depends_on": sorted(wf.dag().upstream(name)),
                        "tags": sorted(wf[name].tags),
                        "map": wf[name].map,
                        "pool": wf[name].pool,
                        "cache": wf[name].cache,
                    }
                    for name in layer
                ]
                for layer in stages
            ],
            "required_params": {param: sorted(users) for param, users in sorted(required.items())},
        }
        print(json.dumps(doc, indent=2))
        return 0
    for i, layer in enumerate(stages, start=1):
        print(f"stage {i}: {_stage(wf, layer)}")
    if required:
        print("\nrequired params:")
        for param, users in sorted(required.items()):
            print(f"  {param}  (used by {', '.join(users)})")
    return 0


def _cmd_ui(args: argparse.Namespace) -> int:
    wf = load_workflow(args.workflow)
    cache = SQLiteCache(args.cache) if args.cache else None
    dashboard = Dashboard(
        wf,
        cache=cache,
        max_concurrency=args.jobs,
        pools=dict(args.pool) or None,
        fail_fast=args.fail_fast,
        timeout=args.timeout,
    )
    try:
        server = DashboardServer(dashboard, args.host, args.port, verbose=args.verbose)
    except OSError as exc:
        if cache is not None:
            cache.close()
        raise DagflowError(f"cannot listen on {args.host}:{args.port}: {exc}") from None
    print(f"dagflow dashboard for {wf.name!r} at {server.url}  (Ctrl+C to stop)", file=sys.stderr)
    if not is_loopback(args.host):
        print(
            f"warning: listening on {args.host}, not just this computer. Anyone who can reach\n"
            "this port can run the workflow with any parameters and read every result.\n"
            "The dashboard has no login; only do this on a network you trust.",
            file=sys.stderr,
        )
    if not args.no_browser:
        webbrowser.open(server.url)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nstopped", file=sys.stderr)
    finally:
        server.server_close()
        if cache is not None:
            cache.close()
    return 0


def _cmd_cache(args: argparse.Namespace) -> int:
    path = Path(args.path)
    if not path.is_file():  # SQLiteCache would silently create an empty database
        raise DagflowError(f"cache file not found: {path}")
    try:
        with SQLiteCache(path) as cache:
            if args.action == "info":
                info = cache.stats()
                if args.json:
                    print(json.dumps(info))
                else:
                    print(f"{path}: {info['entries']} entries, {info['bytes']:,} bytes")
                    if info["entries"]:
                        for label in ("oldest", "newest"):
                            when = datetime.fromtimestamp(info[label]).isoformat(" ", "seconds")
                            print(f"  {label}: {when}")
            else:
                before = len(cache)
                if args.older_than is None:
                    cache.clear()
                    removed = before
                else:
                    removed = cache.purge(args.older_than)
                print(f"removed {removed} of {before} entries from {path}")
    except sqlite3.Error as exc:
        raise DagflowError(f"{path} is not a dagflow cache: {exc}") from exc
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="dagflow", description=__doc__)
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    def common(p: argparse.ArgumentParser) -> None:
        p.add_argument("workflow", help="path/to/file.py[:name] or module[:name]")
        p.add_argument(
            "-t", "--target", action="append", help="only this task and its dependencies"
        )
        p.add_argument(
            "-T", "--tag", action="append", help="also select tasks with this tag (and their deps)"
        )
        p.add_argument(
            "-x",
            "--exclude",
            action="append",
            metavar="TASK",
            help="leave out this task and everything downstream of it; repeatable",
        )

    run = sub.add_parser("run", help="execute a workflow")
    common(run)
    run.add_argument(
        "-p", "--param", action="append", type=parse_param, default=[], metavar="KEY=VALUE"
    )
    run.add_argument(
        "--params-file",
        metavar="PATH",
        help="JSON object of run params; -p flags override its values",
    )
    run.add_argument("-j", "--jobs", type=int, default=8, help="max concurrent tasks")
    run.add_argument(
        "--pool",
        action="append",
        type=parse_pool,
        default=[],
        metavar="NAME=LIMIT",
        help="cap concurrent tasks of a pool (see @task(pool=...)); repeatable",
    )
    run.add_argument("--cache", metavar="PATH", help="SQLite file for cached task results")
    run.add_argument("--fail-fast", action="store_true", help="cancel everything on failure")
    run.add_argument(
        "--refresh",
        action="store_true",
        help="ignore cached results and recompute (fresh results are still cached)",
    )
    run.add_argument(
        "--timeout", type=float, metavar="SECONDS", help="cancel the whole run after this long"
    )
    run.add_argument("--json", action="store_true", help="print results as JSON on stdout")
    run.add_argument(
        "--output",
        "-o",
        metavar="PATH",
        help="also write the JSON results to PATH (keeps the readable summary)",
    )
    run.add_argument(
        "--mermaid",
        metavar="PATH",
        help="write the graph to PATH as a Mermaid diagram coloured by each task's final state",
    )
    run.add_argument(
        "--dry-run", action="store_true", help="validate params and print the plan; run nothing"
    )
    run.add_argument(
        "--events",
        metavar="PATH",
        help="write run events as JSON lines to PATH ('-' for stdout)",
    )
    run.add_argument("-q", "--quiet", action="store_true", help="no live progress output")
    run.set_defaults(handler=_cmd_run)

    graph = sub.add_parser("graph", help="print the dependency graph")
    common(graph)
    graph.add_argument("-f", "--format", choices=("mermaid", "dot"), default="mermaid")
    graph.set_defaults(handler=_cmd_graph)

    plan = sub.add_parser("plan", help="show execution stages without running")
    common(plan)
    plan.add_argument("--json", action="store_true", help="print the plan as JSON on stdout")
    plan.set_defaults(handler=_cmd_plan)

    ui = sub.add_parser("ui", help="open a live web dashboard for a workflow")
    ui.add_argument("workflow", help="path/to/file.py[:name] or module[:name]")
    ui.add_argument(
        "--host", default="127.0.0.1", help="interface to bind (default: localhost only)"
    )
    ui.add_argument("--port", type=int, default=8765)
    ui.add_argument("-j", "--jobs", type=int, default=8, help="max concurrent tasks per run")
    ui.add_argument(
        "--pool",
        action="append",
        type=parse_pool,
        default=[],
        metavar="NAME=LIMIT",
        help="cap concurrent tasks of a pool (see @task(pool=...)); repeatable",
    )
    ui.add_argument("--cache", metavar="PATH", help="SQLite file for cached task results")
    ui.add_argument(
        "--fail-fast", action="store_true", help="cancel a run's tasks on first failure"
    )
    ui.add_argument(
        "--timeout", type=float, metavar="SECONDS", help="cancel each run after this long"
    )
    ui.add_argument("--no-browser", action="store_true", help="don't open a browser tab")
    ui.add_argument("-v", "--verbose", action="store_true", help="log every HTTP request")
    ui.set_defaults(handler=_cmd_ui)

    cache = sub.add_parser("cache", help="inspect or clear a SQLite result cache")
    cache.add_argument("action", choices=("info", "clear"))
    cache.add_argument("path", help="SQLite cache file (as passed to --cache)")
    cache.add_argument("--json", action="store_true", help="info: print as JSON")
    cache.add_argument(
        "--older-than",
        type=float,
        metavar="SECONDS",
        help="clear: only remove entries written more than this long ago",
    )
    cache.set_defaults(handler=_cmd_cache)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        code: int = args.handler(args)
    except (DagflowError, ValueError, OSError, sqlite3.Error) as exc:
        # ValueError: bad run options, e.g. -j 0; OSError/sqlite3: unwritable output or cache path
        print(f"error: {exc}", file=sys.stderr)
        return 2
    return code


if __name__ == "__main__":
    raise SystemExit(main())
