"""The :class:`Workflow` container: register tasks, validate the graph, run it."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterable, Iterator, Mapping
from types import MappingProxyType
from typing import Any, overload

from dagflow.cache import Cache
from dagflow.errors import DuplicateTaskError, MissingInputError, UnknownTagError, UnknownTaskError
from dagflow.events import EventBus, Listener
from dagflow.executor import Executor, RunResult
from dagflow.graph import DAG
from dagflow.task import Task, TaskFn
from dagflow.task import task as make_task


class Workflow:
    """A named collection of tasks whose parameters define a dependency graph.

    >>> wf = Workflow("demo")
    >>> @wf.task
    ... def numbers():
    ...     return [1, 2, 3]
    >>> @wf.task
    ... def total(numbers):
    ...     return sum(numbers)
    >>> wf.run()["total"]
    6
    """

    def __init__(self, name: str = "workflow") -> None:
        if not isinstance(name, str):
            raise TypeError(
                f"Workflow name must be a string, got {type(name).__name__}; "
                "create it empty and register tasks with wf.add(task)"
            )
        self.name = name
        self._tasks: dict[str, Task] = {}

    def __repr__(self) -> str:
        return f"Workflow({self.name!r}, tasks={len(self)})"

    def __len__(self) -> int:
        return len(self._tasks)

    def __iter__(self) -> Iterator[Task]:
        return iter(self._tasks.values())

    def __contains__(self, name: object) -> bool:
        return name in self._tasks

    def __getitem__(self, name: str) -> Task:
        try:
            return self._tasks[name]
        except KeyError:
            raise UnknownTaskError(name, candidates=self._tasks) from None

    @property
    def tasks(self) -> Mapping[str, Task]:
        return MappingProxyType(self._tasks)

    def add(self, *tasks: Task) -> None:
        """Register tasks; all-or-nothing, so a failed call leaves the workflow unchanged."""
        staged: dict[str, Task] = {}
        for item in tasks:
            if not isinstance(item, Task):
                hint = " (decorate it with @task first)" if callable(item) else ""
                raise TypeError(f"Workflow.add() expects Task objects, got {item!r}{hint}")
            if item.name in self._tasks or item.name in staged:
                raise DuplicateTaskError(item.name)
            staged[item.name] = item
        self._tasks.update(staged)

    @overload
    def task(self, fn: TaskFn, /) -> Task: ...

    @overload
    def task(
        self,
        /,
        *,
        name: str | None = None,
        retries: int = 0,
        backoff: float = 0.0,
        jitter: float = 0.0,
        retry_on: type[BaseException] | Iterable[type[BaseException]] = (Exception,),
        timeout: float | None = None,
        cache: bool = False,
        after: Iterable[str | Task] = (),
        tags: Iterable[str] = (),
        pool: str | None = None,
        map: str | None = None,
    ) -> Callable[[TaskFn], Task]: ...

    def task(
        self,
        fn: TaskFn | None = None,
        /,
        *,
        name: str | None = None,
        retries: int = 0,
        backoff: float = 0.0,
        jitter: float = 0.0,
        retry_on: type[BaseException] | Iterable[type[BaseException]] = (Exception,),
        timeout: float | None = None,
        cache: bool = False,
        after: Iterable[str | Task] = (),
        tags: Iterable[str] = (),
        pool: str | None = None,
        map: str | None = None,
    ) -> Task | Callable[[TaskFn], Task]:
        """Decorator form of :func:`dagflow.task` that also registers the task."""

        def register(func: TaskFn) -> Task:
            created = make_task(
                name=name,
                retries=retries,
                backoff=backoff,
                jitter=jitter,
                retry_on=retry_on,
                timeout=timeout,
                cache=cache,
                after=after,
                tags=tags,
                pool=pool,
                map=map,
            )(func)
            self.add(created)
            return created

        return register(fn) if fn is not None else register

    def dag(self) -> DAG:
        """Build the dependency graph from task parameters and ``after=`` links."""
        graph = DAG(self._tasks)
        for item in self._tasks.values():
            for param in item.inputs:
                if param in self._tasks:
                    graph.add_edge(param, item.name)
            for upstream in item.after:
                if upstream not in self._tasks:
                    raise UnknownTaskError(
                        upstream, referenced_by=item.name, candidates=self._tasks
                    )
                graph.add_edge(upstream, item.name)
        return graph

    def to_mermaid(self, result: RunResult | None = None) -> str:
        """Mermaid diagram of the graph; with a finished ``result``, restricted to the tasks
        that run covered and coloured by each task's final state."""
        dag = self.dag()
        if result is None:
            return dag.to_mermaid()
        names = [n for n in result.results if n in self._tasks]
        states = {n: str(result.results[n].state) for n in names}
        return dag.subgraph(names).to_mermaid(states)

    def required_params(self) -> dict[str, list[str]]:
        """Run params with no default, mapped to the tasks that need them."""
        needed: dict[str, list[str]] = {}
        for item in self._tasks.values():
            for param in item.inputs:
                if param not in self._tasks and not item.has_default(param):
                    needed.setdefault(param, []).append(item.name)
        return needed

    def unused_params(self, params: Iterable[str]) -> list[str]:
        """Names in ``params`` that no task takes as a parameter (usually a typo)."""
        known = {p for item in self._tasks.values() for p in item.inputs} - set(self._tasks)
        return sorted(set(params) - known)

    def select(
        self, targets: Iterable[str] | None = None, tags: Iterable[str] | None = None
    ) -> list[str] | None:
        """Combine explicit ``targets`` with every task carrying any of ``tags``.

        Returns ``None`` when neither filter is given (meaning "everything").

        Raises:
            UnknownTagError: ``tags`` were given but no task has any of them.
        """
        chosen = list(targets or ())
        wanted = set(tags or ())
        if wanted:
            tagged = [t.name for t in self._tasks.values() if t.tags & wanted]
            if not tagged:
                raise UnknownTagError(sorted(wanted))
            chosen.extend(name for name in tagged if name not in chosen)
        return chosen or None

    def validate(
        self,
        params: Iterable[str] = (),
        *,
        targets: Iterable[str] | None = None,
        tags: Iterable[str] | None = None,
        pools: Iterable[str] | None = None,
    ) -> DAG:
        """Check the workflow can run with ``params`` and return its (sub)graph.

        When ``pools`` (the names of the pools the run sets a limit for) is given, selected
        tasks that use any other pool are rejected, as they would be at run time.

        Raises:
            ValueError: a selected task uses a pool that has no limit in ``pools``.
            UnknownTaskError: an ``after=`` link or target names no task.
            CycleError: the dependencies are circular.
            MissingInputError: a task has an input nobody provides.
        """
        graph = self.dag()
        selected = self.select(targets, tags)
        if selected:
            graph = graph.subgraph(selected)
        graph.topological_order()
        provided = set(params)
        known_pools = set(pools or ())
        for name in graph:
            item = self._tasks[name]
            missing = [
                p
                for p in item.inputs
                if p not in self._tasks and p not in provided and not item.has_default(p)
            ]
            if missing:
                raise MissingInputError(name, missing, candidates=[*self._tasks, *provided])
            if pools is not None and item.pool is not None and item.pool not in known_pools:
                raise ValueError(f"task {name!r} uses pool {item.pool!r} but the run sets no limit")
        return graph

    def plan(
        self, *, targets: Iterable[str] | None = None, tags: Iterable[str] | None = None
    ) -> list[list[str]]:
        """Execution layers: tasks in the same layer may run concurrently."""
        graph = self.dag()
        selected = self.select(targets, tags)
        return (graph.subgraph(selected) if selected else graph).layers()

    async def arun(
        self,
        params: Mapping[str, Any] | None = None,
        *,
        targets: Iterable[str] | None = None,
        tags: Iterable[str] | None = None,
        max_concurrency: int = 8,
        cache: Cache | None = None,
        fail_fast: bool = False,
        pools: Mapping[str, int] | None = None,
        timeout: float | None = None,
        refresh: bool = False,
        listeners: Iterable[Listener] = (),
    ) -> RunResult:
        """Run the workflow on the current event loop. See :meth:`run`."""
        params = dict(params or {})
        graph = self.validate(params, targets=targets, tags=tags)
        bus = EventBus()
        for listener in listeners:
            bus.subscribe(listener)
        executor = Executor(
            max_concurrency=max_concurrency,
            cache=cache,
            fail_fast=fail_fast,
            pools=pools,
            timeout=timeout,
            refresh=refresh,
            bus=bus,
        )
        return await executor.execute(self.name, self._tasks, graph, params)

    def run(
        self,
        params: Mapping[str, Any] | None = None,
        *,
        targets: Iterable[str] | None = None,
        tags: Iterable[str] | None = None,
        max_concurrency: int = 8,
        cache: Cache | None = None,
        fail_fast: bool = False,
        pools: Mapping[str, int] | None = None,
        timeout: float | None = None,
        refresh: bool = False,
        listeners: Iterable[Listener] = (),
    ) -> RunResult:
        """Validate and run the workflow, blocking until every task has settled.

        Args:
            params: Values for task parameters that aren't other tasks.
            targets: Run only these tasks and what they depend on.
            tags: Also run every task with any of these tags (plus its dependencies).
            max_concurrency: Maximum task attempts in flight at once.
            cache: Backend for tasks declared with ``cache=True``.
            fail_fast: Cancel running tasks as soon as any task fails.
            pools: Limits for named task pools, e.g. ``{"api": 2}`` (see ``@task(pool=...)``).
            timeout: Wall-clock limit (seconds) for the whole run; on expiry running tasks are
                cancelled and the rest skipped.
            refresh: Ignore cached results (skip cache reads) but store the fresh ones.
            listeners: Callables that receive every :class:`~dagflow.events.Event`.

        Raises:
            RuntimeError: If called from a running event loop; use :meth:`arun` there.
        """
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            # Checked before arun() is called so no coroutine is left un-awaited.
            raise RuntimeError(
                "Workflow.run() cannot be called from a running event loop "
                "(e.g. inside async code or a notebook); use `await workflow.arun(...)` instead"
            )
        return asyncio.run(
            self.arun(
                params,
                targets=targets,
                tags=tags,
                max_concurrency=max_concurrency,
                cache=cache,
                fail_fast=fail_fast,
                pools=pools,
                timeout=timeout,
                refresh=refresh,
                listeners=listeners,
            )
        )
