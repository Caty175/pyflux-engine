import os
from uuid import uuid4

import pytest

from pyflux import PyFlux
from pyflux.broker.redis import RedisBroker
from pyflux.workers.redis_worker import process


@pytest.mark.parametrize("raw", ["invalid", '{"id":42}', '{"id":"1-0"}'])
def test_bad_message(raw):
    task = process(PyFlux(), "1-0", raw)
    assert task.status == "FAILED"
    assert task.id == "1-0"


@pytest.mark.skipif(not os.getenv("PYFLUX_TEST_REDIS"), reason="requires Redis")
def test_dispatch_and_results():
    app = PyFlux(clock=lambda: 0)
    app.task(abs)
    broker = RedisBroker(queue=uuid4().hex)
    try:
        low = app.submit("abs", -1, priority=1)
        high = app.submit("abs", None, priority=9)
        delayed = app.submit("abs", -2, delay=10)
        invalid = app.submit("abs", object(), priority=0)
        with pytest.raises(TypeError):
            app.publish_ready(broker)
        assert app.cancel(invalid.id)
        assert delayed.status == "PENDING"
        assert app.publish_ready(broker) == 0
        for original, status in [(high, "FAILED"), (low, "SUCCESS")]:
            assert original.status == "PUBLISHED"
            delivery = broker.receive("test")
            assert broker.pending() == 1
            task = process(app, delivery.message_id, delivery.raw)
            assert task.id == original.id
            assert broker.finish(delivery, task)
            assert broker.pending() == 0
            assert broker.result(task.id)["status"] == status
        assert broker.result(low.id)["result"] == 1
        assert broker.result(delayed.id) is None
    finally:
        keys = list(broker.client.scan_iter(match=broker.prefix + ":*"))
        if keys:
            broker.client.delete(*keys)


@pytest.mark.skipif(not os.getenv("PYFLUX_TEST_REDIS"), reason="requires Redis")
def test_available_consumer_can_continue_while_another_is_busy():
    broker = RedisBroker(queue=uuid4().hex)
    app = PyFlux()
    app.task(abs)
    try:
        for i in range(3):
            app.submit("abs", i)
        app.publish_ready(broker)
        busy = broker.receive("busy")
        for i in (1, 2):
            free = broker.receive("free")
            task = process(app, free.message_id, free.raw)
            assert task.result == i
            assert broker.finish(free, task)
        assert broker.pending() == 1
        assert broker.finish(busy, process(app, busy.message_id, busy.raw))
        assert broker.pending() == 0
    finally:
        keys = list(broker.client.scan_iter(match=broker.prefix + ":*"))
        if keys:
            broker.client.delete(*keys)
