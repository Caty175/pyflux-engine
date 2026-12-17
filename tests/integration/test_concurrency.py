import asyncio
import os
from threading import Event

import pytest

from pyflux import PyFlux


def identify(value):
    return os.getpid(), 10 // value


@pytest.mark.asyncio
async def test_limit_and_priority():
    app = PyFlux()
    gate = asyncio.Event()
    full = asyncio.Event()
    active = peak = 0

    @app.task
    async def work(index):
        nonlocal active, peak
        active += 1
        peak = max(active, peak)
        if active == 2:
            full.set()
        await gate.wait()
        active -= 1
        return index

    tasks = [app.submit("work", i) for i in range(6)]
    runner = asyncio.create_task(app.run_concurrent(2))
    await asyncio.wait_for(full.wait(), 3)
    assert [t.status for t in tasks] == ["RUNNING"] * 2 + ["PENDING"] * 4
    with pytest.raises(RuntimeError):
        await app.run_concurrent()
    with pytest.raises(RuntimeError):
        app.run_next()
    assert app.cancel(tasks[-1].id)
    high = app.submit("work", 10, priority=10)
    gate.set()
    assert await runner == [*tasks[:2], high, *tasks[2:-1]]
    assert peak == 2
    assert [t.result for t in tasks[:-1]] == list(range(5))


@pytest.mark.asyncio
async def test_blocking_io_does_not_stall_loop():
    app = PyFlux()
    release = Event()

    @app.task
    def blocking():
        return release.wait(3)

    @app.task
    async def signal():
        release.set()
        raise ValueError("expected")

    first = app.submit("blocking")
    second = app.submit("signal")
    assert await app.run_concurrent(2) == [first, second]
    assert first.result is True
    assert second.status == "FAILED"
    assert second.error == "ValueError: expected"


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["thread", "process"])
async def test_pool_results(mode):
    app = PyFlux()
    app.task(identify)
    bad = app.submit("identify", 0)
    good = app.submit("identify", value=2)
    assert await app.run_concurrent(2, executor=mode) == [bad, good]
    assert bad.status == "FAILED"
    assert "ZeroDivisionError" in bad.error
    assert good.status == "SUCCESS"
    pid, result = good.result
    assert result == 5
    assert (pid == os.getpid()) == (mode == "thread")


@pytest.mark.asyncio
async def test_cancel_runner():
    app = PyFlux()
    started = asyncio.Event()

    @app.task
    async def wait():
        started.set()
        await asyncio.Event().wait()

    first = app.submit("wait")
    second = app.submit("wait")
    runner = asyncio.create_task(app.run_concurrent(1))
    await started.wait()
    runner.cancel()
    with pytest.raises(asyncio.CancelledError):
        await runner
    assert first.status == "CANCELLED"
    assert second.status == "PENDING"
    assert app.cancel(second.id)
    assert await app.run_concurrent() == []


@pytest.mark.asyncio
async def test_invalid_options():
    app = PyFlux()
    with pytest.raises(ValueError):
        await app.run_concurrent(0)
    with pytest.raises(ValueError):
        await app.run_concurrent(executor="unknown")


def test_sequential_coroutine():
    app = PyFlux()

    @app.task
    async def add():
        return 42

    task = app.submit("add")
    assert app.run_next() is task
    assert task.result == 42


@pytest.mark.asyncio
async def test_follow_up_with_spare_capacity():
    app = PyFlux()
    app.task(abs)

    @app.task
    async def submit_more():
        app.submit("abs", -7)

    app.submit("submit_more")
    first, followup = await app.run_concurrent(4)
    assert first.status == "SUCCESS"
    assert followup.result == 7
