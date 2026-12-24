# dagflow

[![CI](https://github.com/Akshay-Sonare/dagflow/actions/workflows/ci.yml/badge.svg)](https://github.com/Akshay-Sonare/dagflow/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue)
![Typed](https://img.shields.io/badge/typing-mypy%20strict-informational)
![License](https://img.shields.io/badge/license-MIT-green)

**A lightweight, async-first task orchestration engine** — think a pocket-sized
Airflow/Prefect with zero runtime dependencies.

Write plain Python functions. Name a parameter after another task and dagflow wires
up the dependency, then runs the whole graph concurrently with retries, timeouts,
result caching and a live CLI.

```python
from dagflow import Workflow

wf = Workflow("etl")


@wf.task(retries=3, backoff=0.5, jitter=0.2, retry_on=(ConnectionError,))
async def orders():  # async tasks run on the event loop
    return await fetch_orders()


@wf.task(timeout=10)
def rates():  # sync tasks run on worker threads
    return load_exchange_rates()


@wf.task(cache=True)
def revenue(orders, rates):  # depends on `orders` and `rates`
    return sum(o.amount * rates[o.currency] for o in orders)


result = wf.run(max_concurrency=4)
print(result["revenue"])
```

## Features

| | |
|---|---|
| **Dependency injection** | Parameters named after tasks receive their results (pytest-fixture style); other parameters come from run params or defaults. |
| **Run context** | Annotate a parameter with `dagflow.Context` to get the run id, task name and attempt number (`ctx.attempt`, `ctx.max_attempts`, `ctx.is_retry`). It is not a data input and doesn't affect cache keys. |
| **Event-driven scheduler** | A task starts the instant its last dependency finishes, not when a whole "layer" is done. Bounded by a concurrency semaphore. |
| **Sync + async** | `async def` tasks are awaited; blocking functions are moved to threads automatically. |
| **Retries** | Exponential back-off with a cap and exception filtering. Back-off sleeps don't hold a concurrency slot. |
| **Dynamic fan-out** | `@task(map="items")` runs a task once per item of an upstream list, in parallel, each item with its own retries, timeout, cache entry and pool slot; downstream gets the list of results. |
| **Pools** | `@task(pool="api")` plus `wf.run(pools={"api": 2})` caps how many tasks of a pool run at once, on top of `max_concurrency`. |
| **Timeouts** | Per-attempt, distinguishing a real timeout from a `TimeoutError` the task raised itself. |
| **Opt-out** | Raise `dagflow.Skip("reason")` from a task to skip it (and its descendants) on purpose; no retries, and the run still counts as successful. |
| **Run timeout** | `wf.run(timeout=30)` / `dagflow run --timeout 30` cancels running tasks and skips the rest once the whole run exceeds the limit. |
| **Failure handling** | Failed tasks skip only their descendants; independent branches keep going. `fail_fast=True` cancels everything instead. `result.raise_for_failures()` turns a failed run into a `RunFailedError` listing every failed task. |
| **Caching** | Content-addressed keys over the task's *bytecode* and canonicalised inputs, so editing a task invalidates its cache. In-memory (optional `ttl`, LRU `max_size`, and `copy=True` to deep-copy values so a task that mutates a cached list can't corrupt later runs) and SQLite (optional `ttl`) backends, or bring your own via a `Protocol`. `run(refresh=True)` / `--refresh` recomputes cached tasks and stores the fresh results. |
| **Validation up front** | Cycles (with the offending path), unknown tasks and missing inputs are reported before anything runs. The CLI also warns about `-p` params no task uses, with a did-you-mean (`Workflow.unused_params()` for library use). |
| **Partial runs** | `targets=[...]` runs only the requested tasks and their ancestors. |
| **Tag filters** | `tags=[...]` / `-T tag` runs every task carrying a tag, plus what it depends on. Combines with `targets`. |
| **Excluding tasks** | `-x TASK` (repeatable) on `run`/`plan`/`graph` leaves out a task and everything downstream of it, e.g. to skip the slow publish step. Combines with `-t`/`-T`. |
| **Observability** | The run summary lists each failed task (and mapped item) with its error, even with `-q`. Typed lifecycle events on a pub/sub bus; the CLI's live reporter is just one listener. |
| **Visualisation** | Export the graph as Mermaid or Graphviz DOT. |
| **Web dashboard** | `dagflow ui` serves a live, zero-dependency dashboard: graph, timeline, task inspector and run history. |

## Dynamic fan-out

When the amount of work is only known at run time (one call per URL, file, customer…),
map a task over a list. dagflow runs it once per item, concurrently, and gathers the
results in input order:

```python
@wf.task
def skus() -> list[str]:
    return fetch_catalog()


@wf.task(map="skus", retries=2, cache=True)
async def price(skus: str, ctx: Context) -> dict:  # skus is ONE item here
    return await pricing_api(skus)  # ctx.index is the item's position


@wf.task
def cheapest(price: list[dict]) -> dict:  # the gathered list
    return min(price, key=lambda p: p["price"])
```

- **Parallel but bounded:** items share the run's `max_concurrency` and the task's `pool`.
- **Per-item resilience:** each item retries and times out on its own; its cache entry is
  keyed on that item, so re-running with one new item only computes the new one.
- **Clear failures:** if items still fail after retries, the task fails with a `MapError`
  naming them (`2 of 12 items of 'price' failed: [3] …`) and its dependents are skipped.
  Raise `Skip` from an item to drop just that item.
- **Visible:** the CLI prints `⇉ price fans out over 12 items` and shows `price ×12` in the
  summary; the dashboard draws the task as a stack with a live `7/12 done` count and a
  per-item grid.

Try it: `dagflow run examples/price_check.py -j 4` or `dagflow ui examples/price_check.py`.

## Install

```bash
git clone https://github.com/Akshay-Sonare/dagflow.git
cd dagflow
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

## CLI

The repo ships with [an example pipeline](examples/sales_report.py) that pulls
from three simulated sources, one of them flaky:

```bash
dagflow run examples/sales_report.py -p region=EU -p top_n=3 --cache .dagflow.db
```

```
running workflow 'sales_report'
  ▶ customers
  ▶ orders
  ▶ rates
  ↻ orders — ConnectionError: orders API returned 503 [retrying in 0.10s]
  ✓ customers 0.30s
  ...
  ✓ report 0.00s

task                 state      tries     time
customers            success        1    0.30s
orders               success        3    0.92s
...
workflow 'sales_report' succeeded in 0.93s (7 success)
```

Other commands:

```bash
dagflow plan  examples/sales_report.py              # execution stages + required params
dagflow plan  examples/sales_report.py --json       # the same plan as machine-readable JSON
dagflow graph examples/sales_report.py              # Mermaid diagram
dagflow graph examples/sales_report.py -f dot | dot -Tpng > graph.png
dagflow run   examples/sales_report.py -t revenue_by_customer --json
dagflow run   examples/sales_report.py --mermaid run.mmd  # diagram coloured by each task's outcome
dagflow run   examples/sales_report.py --dry-run -p region=EU  # validate params + show stages, run nothing
# the run summary (and --json) also reports the critical path (the slowest dependency chain)
# and, when --cache is used, the cache hit rate
dagflow run   pipeline.py --events events.jsonl     # stream lifecycle events as JSON lines ('-' = stdout)
dagflow run   pipeline.py -o result.json              # keep the readable summary AND save the JSON results
dagflow cache info  .dagflow.db                     # entries, size and age of a --cache file
dagflow cache clear .dagflow.db [--older-than 86400] # drop everything, or only stale entries
dagflow run   pipeline.py --params-file params.json  # JSON object of params; -p overrides it
dagflow run   pipeline.py --cache .dagflow.db --refresh  # recompute everything, re-store results
dagflow run   pipeline.py --pool api=2              # limit tasks declared with @task(pool="api")
dagflow run   pipeline.py -T nightly                # every task tagged "nightly" + its deps
```

## Web dashboard

```bash
dagflow ui examples/sales_report.py
```

Opens a local dashboard (http://127.0.0.1:8765) where you can:

- **See the graph**: tasks laid out by stage, so anything in the same column can run in parallel.
- **Run it**: fill in parameters (required ones are marked), optionally filter by tag, and hit
  **Run** (or ⌘/Ctrl+Enter).
- **Watch it live**: each task lights up as it starts, retries, succeeds, fails or is skipped,
  streamed from the server over Server-Sent Events.
- **Read the timeline**: a Gantt chart of when each task ran, with ticks marking retries, so
  you can see exactly what overlapped.
- **Inspect tasks**: click any task for its docstring, settings, attempts, errors and the
  actual value it returned.
- **Cancel it**: a running run can be stopped from the page (or `POST /api/runs/<id>/cancel`).
- **See the summary**: a finished run shows its cache hit rate and critical path (the slowest chain).
- **Browse history**: recent runs are kept in memory; click one to replay it.

It is built with the standard library only (`http.server` plus a single HTML page with no
build step), so `dagflow` still has zero runtime dependencies. It binds to localhost by
default; useful flags are `--port`, `--cache results.db`, `-j`, `--pool`, `--timeout`,
`--fail-fast` (the last two apply to every run started from the page) and `--no-browser`.

The JSON API behind it is usable on its own:

| Method | Path | |
|---|---|---|
| `GET` | `/api/workflow` | tasks, edges, stages, parameters, tags |
| `POST` | `/api/runs` | start a run: `{"params": {...}, "tags": [...], "targets": [...]}` |
| `GET` | `/api/runs` | recent runs, newest first |
| `GET` | `/api/runs/<id>` | one run with all its events and results |
| `GET` | `/api/runs/<id>/export` | the run's JSON as a file download (also linked from the page) |
| `POST` | `/api/runs/<id>/cancel` | stop a running run (`409` if it already finished) |
| `GET` | `/api/runs/<id>/events` | live `text/event-stream` of events |

The example's graph, as produced by `dagflow graph`:

```mermaid
graph TD
    customers["customers"]
    orders["orders"]
    rates["rates"]
    orders_eur["orders_eur"]
    revenue_by_customer["revenue_by_customer"]
    top_customers["top_customers"]
    report["report"]
    customers --> revenue_by_customer
    orders --> orders_eur
    orders_eur --> revenue_by_customer
    rates --> orders_eur
    revenue_by_customer --> top_customers
    top_customers --> report
```

## Architecture

```
src/dagflow/
├── task.py       Task dataclass, RetryPolicy, @task decorator (signature introspection)
├── graph.py      DAG: Kahn topological sort, cycle path extraction, layers, subgraphs, exports
├── workflow.py   Workflow: registration, graph building, validation, run()/arun()
├── executor.py   Async scheduler: semaphore, retries, timeouts, skip/cancel propagation
├── cache.py      Cache Protocol, MemoryCache, SQLiteCache, deterministic cache keys
├── events.py     Event types and EventBus
├── errors.py     Exception hierarchy rooted at DagflowError
├── cli.py        argparse CLI and live console reporter
├── server.py     web dashboard: run threads, JSON API, Server-Sent Events
└── ui/index.html the dashboard page (vanilla JS + SVG, no build step)
```

How a run works:

1. `Workflow.validate()` builds the `DAG` from task signatures, trims it to the
   requested targets, topologically sorts it (raising `CycleError` with the cycle
   path) and checks every input has a source.
2. `Executor.execute()` launches every task with no pending dependencies as an
   `asyncio.Task`, then loops on `asyncio.wait(..., FIRST_COMPLETED)`.
3. Each success decrements its children's pending-dependency counters; children
   reaching zero are launched immediately. Each failure marks its descendants
   `SKIPPED` (or, with `fail_fast`, cancels all in-flight work).
4. Every state change is published as an `Event`, which the CLI renders live.

## Development

```bash
pytest --cov          # tests (+ doctests) with coverage
mypy                  # strict type checking
ruff check . && ruff format --check .
python benchmarks/scheduler.py   # scheduler overhead: no-op tasks per second
```

CI runs lint and type checks, plus the test suite on Linux, macOS and Windows
across Python 3.11 – 3.13.

## License

MIT
