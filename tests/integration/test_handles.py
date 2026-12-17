import os
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from uuid import uuid4

import pytest

from pyflux import PyFlux, TaskHandle
from pyflux.workers.redis_worker import serve


def test_local_handles_and_defaults():
    app = PyFlux()

    @app.task(priority=9, max_retries=2)
    def invoice(order, *, priority, delay, max_retries):
        return [order, priority, delay, max_retries]

    @app.task
    def other():
        return None

    assert invoice(1, priority=2, delay=3, max_retries=4) == [1, 2, 3, 4]
    low = other.delay()
    handle = invoice.delay(123, priority=2, delay=3, max_retries=4)
    assert isinstance(handle, TaskHandle)
    assert handle.status() == "PENDING"
    with pytest.raises(TimeoutError):
        handle.result(timeout=0)
    task = app.run_next()
    assert (task.id, task.priority, task.max_retries) == (handle.id, 9, 2)
    assert handle.result(timeout=0) == [123, 2, 3, 4]
    assert handle.status() == "SUCCESS"
    assert app.cancel(low.id)
    with pytest.raises(RuntimeError, match="CANCELLED"):
        low.result()
    default = app.submit("invoice", 2)
    override = app.submit("invoice", 3, priority=0, max_retries=0)
    assert (default.priority, default.max_retries) == (9, 2)
    assert (override.priority, override.max_retries) == (0, 0)


def test_shared_function_and_builtin():
    first, second = PyFlux(), PyFlux()

    def square(value):
        return value * value

    one = first.task(square)
    two = second.task(square)
    a, b = one.delay(2), two.delay(3)
    c = first.task(abs).delay(-4)
    first.run_all()
    assert a.result() == c.result() == 4
    assert b.status() == "PENDING"
    second.run_all()
    assert b.result() == 9


@pytest.mark.parametrize(
    "options", [{"priority": True}, {"max_retries": -1}, {"max_retries": 1.5}]
)
def test_bad_options(options):
    with pytest.raises(ValueError):
        PyFlux().task(**options)


@pytest.mark.skipif(not os.getenv("PYFLUX_TEST_REDIS"), reason="requires Redis")
def test_delay_with_live_redis_worker():
    app = PyFlux(
        broker_url=os.getenv("PYFLUX_REDIS_URL", "redis://127.0.0.1:16379/0"),
        queue=uuid4().hex,
    )
    broker = app.broker
    calls = []

    @app.task(priority=5, max_retries=1)
    def generate_invoice(order_id):
        calls.append(order_id)
        if len(calls) == 1:
            raise ValueError("temporary")
        return {"invoice": order_id}

    @app.task()
    def fail():
        raise ValueError("permanent")

    stop = Event()
    try:
        handle = generate_invoice.delay(12345)
        failed = fail.delay()
        assert handle.status() == "PUBLISHED"
        with ThreadPoolExecutor(max_workers=1) as pool:
            worker = pool.submit(serve, app, broker, "invoice", shutdown=stop)
            try:
                assert handle.result(timeout=10) == {"invoice": 12345}
                assert handle.status() == "SUCCESS"
                assert calls == [12345, 12345]
                with pytest.raises(RuntimeError, match="permanent"):
                    failed.result(timeout=5)
                assert failed.status() == "FAILED"
            finally:
                stop.set()
            worker.result()
    finally:
        keys = list(broker.client.scan_iter(match=broker.prefix + ":*"))
        if keys:
            broker.client.delete(*keys)
