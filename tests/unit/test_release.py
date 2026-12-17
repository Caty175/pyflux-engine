"""Compatibility checks for the distribution and profiling changes."""

from dataclasses import asdict

from pyflux import PyFlux, Task
from pyflux.demo import app


def test_packaged_default_registry():
    assert app.resolve("square")(12) == 144


def test_slotted_task_roundtrip():
    task = Task("abs", (-7,))
    assert asdict(task)["id"] == task.id
    assert asdict(task)["args"] == (-7,)


def test_delayed_heap_drain_matches_stable_order():
    now = 0
    engine = PyFlux(clock=lambda: now)
    engine.task(abs)
    tasks = [engine.submit("abs", -i, priority=i % 10, delay=i % 3) for i in range(500)]
    for task in tasks[::7]:
        assert engine.cancel(task.id)
    now = 3
    expected = sorted(
        (t for t in tasks if t.status == "PENDING"), key=lambda t: -t.priority
    )
    assert engine.run_all() == expected
    assert all(t.result == abs(t.args[0]) for t in expected)
