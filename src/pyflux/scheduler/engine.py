import heapq
from collections.abc import Callable, Mapping
from functools import wraps
from itertools import count
from math import isfinite
from queue import Full
from threading import Lock, RLock
from time import monotonic
from typing import Any, Literal, overload

from ..algorithms.heap import BinaryHeap, Entry, SortedQueue
from ..algorithms.token_bucket import TokenBucket
from ..broker.redis import RedisBroker
from ..core.executor import execute
from ..core.handle import RegisteredTask, TaskHandle, bind_delay
from ..core.registry import Function, TaskRegistry
from ..core.task import Task
from ..workers.concurrent import drain
from ..workflows.engine import Step, Workflow


def synchronized[**P, T](method: Callable[P, T]) -> Callable[P, T]:
    @wraps(method)
    def locked(*args: P.args, **kwargs: P.kwargs) -> T:
        app = args[0]
        assert isinstance(app, PyFlux)
        with app._lock:
            return method(*args, **kwargs)

    return locked


class PyFlux:
    def __init__(
        self,
        *,
        broker_url: str | None = None,
        queue: str | None = None,
        scheduler: Literal["heap", "sorted"] = "heap",
        capacity: int | None = None,
        limiter: TokenBucket | None = None,
        aging_interval: float | None = None,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        if scheduler not in ("heap", "sorted"):
            raise ValueError("Unknown scheduler")
        if capacity is not None and (type(capacity) is not int or capacity <= 0):
            raise ValueError("capacity must be a positive integer")
        if aging_interval is not None and (
            not isfinite(aging_interval) or aging_interval <= 0
        ):
            raise ValueError("aging_interval must be finite and positive")
        self._lock = RLock()
        self._runner = Lock()
        self._registry = TaskRegistry()
        self._ready = BinaryHeap() if scheduler == "heap" else SortedQueue()
        self._delayed: list[tuple[float, Entry]] = []
        self._pending: dict[str, tuple[Task, Function, Entry]] = {}
        self._sequence = count()
        self._clock = clock
        self._limiter = limiter
        self._capacity = capacity
        self._aging = aging_interval

        self.broker_url = broker_url
        self.broker = RedisBroker(broker_url, queue) if broker_url is not None else None
        self._defaults: dict[str, tuple[int, int]] = {}

    @overload
    def task[**P, R](
        self, function: Callable[P, R], *, priority: int = 5, max_retries: int = 0
    ) -> RegisteredTask[P, R]: ...

    @overload
    def task(
        self, function: None = None, *, priority: int = 5, max_retries: int = 0
    ) -> Callable[..., RegisteredTask[..., Any]]: ...

    def task(
        self,
        function: Function | None = None,
        *,
        priority: int = 5,
        max_retries: int = 0,
    ) -> Any:
        if type(priority) is not int or type(max_retries) is not int or max_retries < 0:
            raise ValueError(
                "Expected integer priority and nonnegative integer max_retries"
            )

        def register(fn: Function) -> RegisteredTask[..., Any]:
            name = fn.__name__

            def delay(*args: Any, **kwargs: Any) -> TaskHandle:
                with self._lock:
                    task = self._enqueue(name, args, kwargs, priority, 0, max_retries)
                    if self.broker:
                        try:
                            self.publish_ready(self.broker)
                        except Exception:
                            # A failed call returns no handle. Remove its local entry.
                            self.cancel(task.id)
                            raise
                    return TaskHandle(task, self.broker)

            with self._lock:
                self._registry.register(fn)
                self._defaults[name] = priority, max_retries
                return bind_delay(fn, delay)

        return register if function is None else register(function)

    @synchronized
    def submit(
        self,
        name: str,
        /,
        *args: Any,
        priority: int | None = None,
        delay: float = 0,
        max_retries: int | None = None,
        **kwargs: Any,
    ) -> Task:
        default_priority, default_retries = self._defaults[name]
        return self._enqueue(
            name,
            args,
            kwargs,
            default_priority if priority is None else priority,
            delay,
            default_retries if max_retries is None else max_retries,
        )

    def _enqueue(
        self,
        name: str,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        priority: int,
        delay: float,
        max_retries: int,
    ) -> Task:
        function = self._registry.resolve(name)
        if type(priority) is not int or not isfinite(delay) or delay < 0:
            raise ValueError("Expected integer priority and finite nonnegative delay")
        if self._capacity is not None and len(self._pending) >= self._capacity:
            raise Full("Task queue is full")
        if type(max_retries) is not int or max_retries < 0:
            raise ValueError("max_retries must be a nonnegative integer")
        task = Task(name, args, kwargs, priority, max_retries)
        due = self._clock() + delay
        # All ready tasks gain now / interval, so omit that common term.
        score = priority if self._aging is None else priority - due / self._aging
        entry = (score, -next(self._sequence), task.id)
        if delay:
            heapq.heappush(self._delayed, (due, entry))
        else:
            self._ready.push(entry)
        self._pending[task.id] = task, function, entry
        return task

    @synchronized
    def cancel(self, task_id: str) -> bool:
        pending = self._pending.pop(task_id, None)
        if pending is None:
            return False
        task, _, entry = pending
        for i, (_, delayed) in enumerate(self._delayed):
            if delayed == entry:
                self._delayed.pop(i)
                heapq.heapify(self._delayed)
                break
        else:
            self._ready.remove(entry)
        task.status = "CANCELLED"
        return True

    @synchronized
    def _has_ready(self) -> bool:
        return self._promote_due()

    def _promote_due(self) -> bool:
        """Caller holds the scheduler lock."""
        now = self._clock()
        while self._delayed and self._delayed[0][0] <= now:
            self._ready.push(heapq.heappop(self._delayed)[1])
        return bool(self._ready.items)

    @synchronized
    def _claim_entry(
        self, *, limited: bool = True
    ) -> tuple[Task, Function, Entry] | None:
        if not self._promote_due():
            return None
        if limited and self._limiter and not self._limiter.try_acquire():
            return None
        entry = self._ready.pop()
        if entry is None:
            return None
        return self._pending.pop(entry[2])

    def _claim(self, *, limited: bool = True) -> tuple[Task, Function] | None:
        item = self._claim_entry(limited=limited)
        return item[:2] if item else None

    @synchronized
    def resolve(self, name: str) -> Function:
        return self._registry.resolve(name)

    def publish_ready(self, broker: RedisBroker) -> int:
        """Publish eligible tasks in dispatch order. Retain unsent entries on error."""
        self._start()
        try:
            broker.setup()
            count_sent = 0
            while True:
                with self._lock:
                    claimed = self._claim_entry()
                    if claimed is None:
                        return count_sent
                    task, function, entry = claimed
                    try:
                        broker.publish(task)
                    except Exception:
                        self._pending[task.id] = task, function, entry
                        self._ready.push(entry)
                        raise
                    task.status = "PUBLISHED"
                    count_sent += 1
        finally:
            self._runner.release()

    def _start(self) -> None:
        if not self._runner.acquire(blocking=False):
            raise RuntimeError("This app already has an active runner")

    def _execute_next(self) -> Task | None:
        if (claimed := self._claim()) is None:
            return None
        task, function = claimed
        execute(task, function)
        return task

    def run_next(self) -> Task | None:
        self._start()
        try:
            return self._execute_next()
        finally:
            self._runner.release()

    def run_all(self) -> list[Task]:
        self._start()
        try:
            completed = []
            while (task := self._execute_next()) is not None:
                completed.append(task)
            return completed
        finally:
            self._runner.release()

    async def run_concurrent(
        self, concurrency: int = 4, *, executor: Literal["thread", "process"] = "thread"
    ) -> list[Task]:
        """Drain ready work concurrently and return tasks in dispatch order."""
        self._start()
        try:
            return await drain(
                lambda: self._claim(limited=False),
                concurrency,
                executor,
                limiter=self._limiter,
                has_ready=self._has_ready,
            )
        finally:
            self._runner.release()

    async def run_workflow(
        self,
        steps: Mapping[str, Step],
        concurrency: int = 4,
        *,
        executor: Literal["thread", "process"] = "thread",
    ) -> dict[str, Task]:
        self._start()
        try:
            workflow = Workflow(steps, self.resolve)
            await drain(
                workflow.claim,
                concurrency,
                executor,
                limiter=self._limiter,
                has_ready=lambda: bool(workflow.ready),
                complete=workflow.complete,
            )
            return workflow.tasks
        finally:
            self._runner.release()
