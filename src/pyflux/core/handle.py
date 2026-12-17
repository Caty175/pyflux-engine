from collections.abc import Callable
from functools import wraps
from inspect import isfunction
from math import isfinite
from time import monotonic, sleep
from typing import Any, Protocol, cast

from ..broker.redis import RedisBroker
from .task import Task


class TaskHandle:
    """A local task or Redis submission with a bounded result wait."""

    def __init__(self, task: Task, broker: RedisBroker | None):
        self._task = task
        self._broker = broker
        self._record: dict[str, Any] | None = None

    @property
    def id(self) -> str:
        return self._task.id

    def status(self) -> str:
        if self._broker and self._record is None and self._task.status == "PUBLISHED":
            self._record = self._broker.result(self.id)
        return str(self._record["status"]) if self._record else self._task.status

    def result(self, timeout: float = 30) -> Any:
        if not isfinite(timeout) or timeout < 0:
            raise ValueError("timeout must be finite and nonnegative")
        deadline = monotonic() + timeout
        while True:
            state = self.status()
            if state == "SUCCESS":
                return self._record["result"] if self._record else self._task.result
            if state in ("FAILED", "CANCELLED", "SKIPPED"):
                error = self._record["error"] if self._record else self._task.error
                raise RuntimeError(f"{self.id} {state}: {error or state}")
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError(self.id)
            sleep(min(0.05, remaining))


class RegisteredTask[**P, R](Protocol):
    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R: ...
    def delay(self, *args: P.args, **kwargs: P.kwargs) -> TaskHandle: ...


def bind_delay[**P, R](
    function: Callable[P, R], delay: Callable[P, TaskHandle]
) -> RegisteredTask[P, R]:
    # Keep function identity for plain decorators and process-pool pickling.
    plain = isfunction(function)
    if plain and not hasattr(function, "delay"):
        target = function
    else:

        @wraps(function)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            return function(*args, **kwargs)

        target = wrapper
    cast(Any, target).delay = delay
    return cast(RegisteredTask[P, R], target)
