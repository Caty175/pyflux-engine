import asyncio

import pytest

from pyflux import CycleError, PyFlux, Step, TokenBucket


@pytest.mark.asyncio
async def test_pipeline_without_level_barriers():
    app = PyFlux()
    release = asyncio.Event()
    started = asyncio.Event()

    @app.task
    async def slow():
        started.set()
        await release.wait()
        return 3

    @app.task
    async def fast():
        await started.wait()
        return 4

    @app.task
    def add(inputs):
        return sum(inputs.values())

    @app.task
    async def unlock(inputs):
        release.set()
        return inputs["fast"] * 2

    steps = {
        "join": Step("add", ("slow", "next"), pass_inputs=True),
        "slow": Step("slow"),
        "fast": Step("fast"),
        "next": Step("unlock", ("fast",), pass_inputs=True),
    }
    tasks = await asyncio.wait_for(app.run_workflow(steps, 2), 3)
    assert tasks["join"].result == 11
    assert all(t.status == "SUCCESS" for t in tasks.values())


@pytest.mark.asyncio
async def test_preflight_and_failure():
    app = PyFlux()
    calls = []

    @app.task
    def record(n):
        calls.append(n)
        return 1 / n

    valid = Step("record", args=(1,))
    with pytest.raises(CycleError):
        await app.run_workflow({"ok": valid, "bad": Step("record", ("bad",))})
    with pytest.raises(KeyError):
        await app.run_workflow({"ok": valid, "bad": Step("unknown")})
    assert not calls
    assert await app.run_workflow({}) == {}
    tasks = await app.run_workflow(
        {
            "ok": valid,
            "fail": Step("record", args=(0,)),
            "join": Step("record", ("ok", "fail")),
            "end": Step("record", ("join",)),
        }
    )
    assert sorted(calls) == [0, 1]
    assert tasks["fail"].status == "FAILED"
    assert tasks["join"].status == tasks["end"].status == "SKIPPED"
    assert tasks["ok"].result == 1


@pytest.mark.asyncio
async def test_limited_drains(monkeypatch):
    now = 0

    async def advance(delay):
        nonlocal now
        now += delay

    monkeypatch.setattr(asyncio, "sleep", advance)
    app = PyFlux(limiter=TokenBucket(2, clock=lambda: now))
    app.task(abs)
    for i in range(3):
        app.submit("abs", i)
    assert len(await app.run_concurrent()) == 3
    assert now == 1
    tasks = await app.run_workflow({"a": Step("abs", args=(-1,))})
    assert tasks["a"].result == 1
    assert now == 1.5
