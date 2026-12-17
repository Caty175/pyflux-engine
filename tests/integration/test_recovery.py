import os
from multiprocessing import get_context
from threading import Event
from time import monotonic, sleep
from uuid import uuid4

import pytest
from redis.exceptions import RedisError

from pyflux import PyFlux
from pyflux.broker.redis import RedisBroker, retry_delay
from pyflux.workers.redis_worker import process, serve


@pytest.fixture
def broker():
    if not os.getenv("PYFLUX_TEST_REDIS"):
        pytest.skip("requires Redis")
    instance = RedisBroker(queue=uuid4().hex, lease_ms=1000)
    instance.setup()
    try:
        yield instance
    finally:
        keys = list(instance.client.scan_iter(match=instance.prefix + ":*"))
        if keys:
            instance.client.delete(*keys)


def test_backoff():
    for attempt, ceiling in enumerate([2, 4, 8, 16, 32, 60, 60], 1):
        assert ceiling / 2 <= retry_delay(attempt) <= ceiling


def test_lease_and_duplicate_publish(broker):
    app = PyFlux()
    app.task(abs)
    task = app.submit("abs", -7)
    app.publish_ready(broker)
    broker.publish(task)
    assert broker.client.xlen(broker.stream) == 1
    first = broker.receive("first")
    for _ in range(3):
        sleep(0.4)
        assert broker.renew(first)
    assert broker.receive("other") is None
    # A blocking read can return before Redis considers the entry stale.
    deadline = monotonic() + 5
    while (second := broker.receive("second")) is None:
        assert monotonic() < deadline, "Expired lease was never reclaimed"
    assert second.message_id == first.message_id
    assert not broker.renew(first)
    stale = process(app, first.message_id, first.raw)
    stale.result = 123
    assert not broker.finish(first, stale)
    assert broker.pending() == 1
    assert broker.result(task.id) is None
    assert broker.finish(second, process(app, second.message_id, second.raw))
    broker.publish(task)
    assert broker.client.xlen(broker.stream) == 0
    assert broker.result(task.id)["result"] == 7


@pytest.mark.parametrize("permanent", [True, False])
def test_retry(broker, permanent):
    app = PyFlux()
    calls = []

    @app.task
    def flaky():
        calls.append(1)
        if permanent or len(calls) == 1:
            raise ValueError("temporary")
        return 42

    task = app.submit("flaky", max_retries=1)
    app.publish_ready(broker)
    first = broker.receive("first")
    assert broker.finish(first, process(app, first.message_id, first.raw))
    assert broker.pending() == 0
    assert broker.result(task.id) is None
    assert broker.client.zcard(broker.retries) == 1
    assert broker.receive("second") is None
    deadline = monotonic() + 5
    while (second := broker.receive("second")) is None:
        assert monotonic() < deadline, "Scheduled retry never became available"
    assert broker.finish(second, process(app, second.message_id, second.raw))
    assert broker.pending() == broker.client.zcard(broker.retries) == 0
    result = broker.result(task.id)
    assert result["attempt"] == 2
    assert broker.client.xlen(broker.dead) == int(permanent)
    if permanent:
        assert result["status"] == "FAILED"
        assert task.id in broker.client.xrange(broker.dead)[0][1]["data"]
    else:
        assert result["result"] == 42


def capacity_worker(queue, name, capacity):
    broker = RedisBroker(queue=queue, lease_ms=1000)
    app = PyFlux()

    @app.task
    def hold(index):
        starts = broker.client.incr(f"{broker.prefix}:starts:{index}")
        if name == "large":
            sleep(60)
        return [index, starts]

    serve(app, broker, name, capacity=capacity)


def eventually(check):
    deadline = monotonic() + 15
    while not check():
        assert monotonic() < deadline, "Timed out waiting for worker progress"
        sleep(0.025)


def test_capacity_and_recovery_of_all_slots(broker):
    queue = broker.prefix.removeprefix("pyflux:")
    ctx = get_context("spawn")
    large = ctx.Process(target=capacity_worker, args=(queue, "large", 2))
    small = ctx.Process(target=capacity_worker, args=(queue, "small", 1))
    app = PyFlux()

    @app.task
    def hold(index):
        return index

    tasks = [app.submit("hold", i) for i in range(5)]
    app.publish_ready(broker)
    try:
        large.start()
        eventually(lambda: broker.client.exists(broker.prefix + ":starts:1"))
        assert broker.pending() == 2
        small.start()
        eventually(lambda: broker.result(tasks[-1].id))
        sleep(1.4)  # The spare consumer must respect both renewed leases.
        assert broker.pending() == 2
        for i, task in enumerate(tasks):
            record = broker.result(task.id)
            if i < 2:
                assert record is None
            else:
                assert record["worker"] == "small"
                assert record["result"] == [i, 1]
        large.terminate()
        large.join(5)
        assert not large.is_alive()
        eventually(lambda: all(broker.result(t.id) for t in tasks))
        for i, task in enumerate(tasks[:2]):
            record = broker.result(task.id)
            assert record["pid"] == small.pid
            assert record["result"] == [i, 2]
        assert broker.pending() == broker.client.xlen(broker.stream) == 0
    finally:
        for worker in (large, small):
            if worker.is_alive():
                worker.terminate()
                worker.join(5)


def test_worker_survives_redis_errors_and_lost_lease(broker, monkeypatch, caplog):
    app = PyFlux()
    app.task(abs)
    task = app.submit("abs", -12)
    app.publish_ready(broker)
    shutdown = Event()
    receive, finish = broker.receive, broker.finish
    failures = iter(["receive", "finish", "lease", "success"])

    def unreliable_receive(name):
        if monotonic() > deadline:
            raise AssertionError("Recovery timed out")
        if not getattr(unreliable_receive, "started", False):
            unreliable_receive.started = True
            assert next(failures) == "receive"
            raise RedisError("temporary read failure")
        return receive(name)

    def unreliable_finish(delivery, result):
        step = next(failures)
        if step == "finish":
            raise RedisError("temporary write failure")
        if step == "lease":
            broker.client.delete(f"{broker.prefix}:lease:{delivery.message_id}")
        accepted = finish(delivery, result)
        if accepted:
            shutdown.set()
        return accepted

    monkeypatch.setattr(broker, "receive", unreliable_receive)
    monkeypatch.setattr(broker, "finish", unreliable_finish)
    deadline = monotonic() + 12
    serve(app, broker, "resilient", shutdown=shutdown)
    assert "Lost lease" in caplog.text
    assert broker.result(task.id)["result"] == 12
    assert broker.pending() == 0


@pytest.mark.parametrize("capacity", [0, -1, True, 1.5])
def test_invalid_capacity(capacity):
    with pytest.raises(ValueError, match="capacity"):
        serve(PyFlux(), RedisBroker(), "bad", capacity=capacity)
