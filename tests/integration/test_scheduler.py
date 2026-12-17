from queue import Full

import pytest

from pyflux import PyFlux


@pytest.fixture(params=["heap", "sorted"])
def scheduler(request):
    return request.param


def test_order_and_delay(scheduler):
    now = 0
    app = PyFlux(scheduler=scheduler, clock=lambda: now)
    app.task(abs)
    early = app.submit("abs", -1, priority=10, delay=3)
    later = app.submit("abs", -2, priority=10)
    low = app.submit("abs", -3, priority=1)
    assert app.run_next() is later
    now = 3
    tie = app.submit("abs", -4, priority=10)
    assert app.run_all() == [early, tie, low]
    delayed = app.submit("abs", -5, delay=2)
    assert app.run_all() == []
    assert delayed.status == "PENDING"
    now = 5
    assert app.run_next() is delayed


def test_cancel_and_capacity(scheduler):
    app = PyFlux(scheduler=scheduler, capacity=2)
    app.task(abs)
    ready = app.submit("abs", 1)
    waiting = app.submit("abs", 2, delay=100)
    with pytest.raises(Full):
        app.submit("abs", 3)
    assert app.cancel(waiting.id)
    next_task = app.submit("abs", 4)
    assert app.cancel(ready.id)
    assert not app.cancel(ready.id)
    assert ready.status == waiting.status == "CANCELLED"
    assert app.run_all() == [next_task]
    assert not app.cancel(next_task.id)


def test_aging_only_counts_ready_time(scheduler):
    now = 0
    app = PyFlux(scheduler=scheduler, aging_interval=2, clock=lambda: now)
    app.task(abs)
    old = app.submit("abs", 1, priority=1)
    delayed = app.submit("abs", 2, priority=2, delay=20)
    now = 20
    new = app.submit("abs", 3, priority=10)
    assert app.run_all() == [old, new, delayed]


@pytest.mark.parametrize(
    "options", [{"capacity": 0}, {"aging_interval": -1}, {"scheduler": "bad"}]
)
def test_invalid_settings(options):
    with pytest.raises(ValueError):
        PyFlux(**options)


def test_invalid_delay():
    app = PyFlux()
    app.task(abs)
    with pytest.raises(ValueError):
        app.submit("abs", 1, delay=-1)
