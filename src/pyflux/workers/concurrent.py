import asyncio
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from functools import partial
from inspect import iscoroutinefunction

from ..algorithms.token_bucket import TokenBucket
from ..core.registry import Function
from ..core.task import Task


async def drain(
    claim: Callable[[], tuple[Task, Function] | None],
    concurrency: int,
    executor: str,
    *,
    limiter: TokenBucket | None,
    has_ready: Callable[[], bool],
    complete: Callable[[Task], None] | None = None,
) -> list[Task]:
    if type(concurrency) is not int or concurrency < 1:
        raise ValueError("concurrency must be a positive integer")
    if executor not in ("thread", "process"):
        raise ValueError("executor must be thread or process")

    pool = (ThreadPoolExecutor if executor == "thread" else ProcessPoolExecutor)(
        max_workers=concurrency
    )
    slots = asyncio.Semaphore(concurrency)
    active: set[asyncio.Task[None]] = set()
    dispatched: list[Task] = []
    loop = asyncio.get_running_loop()

    async def run(task: Task, function: Function) -> None:
        try:
            if iscoroutinefunction(function):
                task.result = await function(*task.args, **task.kwargs)
            else:
                call = partial(function, *task.args, **task.kwargs)
                task.result = await loop.run_in_executor(pool, call)
        except asyncio.CancelledError:
            task.status = "CANCELLED"
            raise
        except Exception as exc:  # noqa: BLE001 - isolate user task failures
            task.error = f"{type(exc).__name__}: {exc}"
            task.status = "FAILED"
        else:
            task.status = "SUCCESS"
        finally:
            slots.release()
            if complete:
                complete(task)

    try:
        async with asyncio.TaskGroup() as group:
            while True:
                # Reserve a slot before dequeueing so pending tasks remain cancellable.
                await slots.acquire()
                if limiter is not None:
                    if has_ready():
                        await limiter.acquire()
                        claimed = claim()
                    else:
                        claimed = None
                else:
                    claimed = claim()
                if claimed is None:
                    slots.release()
                    if not active:
                        break
                    _, remaining = await asyncio.wait(
                        active, return_when=asyncio.FIRST_COMPLETED
                    )
                    active.intersection_update(remaining)
                    continue
                task, function = claimed
                task.status = "RUNNING"
                dispatched.append(task)
                child = group.create_task(run(task, function))
                active.add(child)
                child.add_done_callback(active.discard)
    finally:
        # Cancellation can reach a child before it starts. Wait for pool work
        # to finish without blocking the loop before releasing the runner.
        await asyncio.to_thread(pool.shutdown, cancel_futures=True)
        for task in dispatched:
            if task.status == "RUNNING":
                task.status = "CANCELLED"
    return dispatched
