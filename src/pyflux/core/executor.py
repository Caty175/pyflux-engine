import asyncio
from inspect import iscoroutinefunction

from .registry import Function
from .task import Task


def execute(task: Task, function: Function) -> None:
    task.status = "RUNNING"
    try:
        if iscoroutinefunction(function):
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                task.result = asyncio.run(function(*task.args, **task.kwargs))
            else:
                raise RuntimeError(
                    "Use await app.run_concurrent() inside an event loop"
                )
        else:
            task.result = function(*task.args, **task.kwargs)
    except asyncio.CancelledError:
        task.status = "CANCELLED"
    except Exception as exc:  # noqa: BLE001 - isolate user task failures
        task.error = f"{type(exc).__name__}: {exc}"
        task.status = "FAILED"
    else:
        task.status = "SUCCESS"
