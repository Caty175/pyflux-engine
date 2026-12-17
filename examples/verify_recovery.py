"""Run a live worker crash against an isolated Redis queue."""

import json
from multiprocessing import get_context
from time import monotonic, sleep
from uuid import uuid4

from pyflux import PyFlux
from pyflux.broker.redis import RedisBroker
from pyflux.workers.redis_worker import serve

app = PyFlux()


@app.task
def invoice(queue, order):
    broker = RedisBroker(queue=queue)
    if broker.client.incr(broker.prefix + ":starts") == 1:
        sleep(60)
    return order


def worker(queue, name):
    serve(app, RedisBroker(queue=queue, lease_ms=1500), name)


def verify():
    queue = "crash-" + uuid4().hex
    broker = RedisBroker(queue=queue, lease_ms=1500)
    ctx = get_context("spawn")
    first = ctx.Process(target=worker, args=(queue, "original"))
    second = ctx.Process(target=worker, args=(queue, "replacement"))
    try:
        task = app.submit("invoice", queue, 12345)
        app.publish_ready(broker)
        first.start()
        deadline = monotonic() + 20
        while not broker.client.exists(broker.prefix + ":starts"):
            if monotonic() > deadline or not first.is_alive():
                raise RuntimeError("Task did not start")
            sleep(0.02)
        first.terminate()
        first.join(5)
        start = monotonic()
        if first.is_alive() or broker.pending() != 1:
            raise RuntimeError("Expected one interrupted task")
        second.start()
        while (record := broker.result(task.id)) is None:
            if monotonic() - start > 15 or not second.is_alive():
                raise RuntimeError("Recovery timed out")
            sleep(0.02)
        starts = int(broker.client.get(broker.prefix + ":starts"))
        if (
            starts != 2
            or record["pid"] != second.pid
            or record["result"] != 12345
            or broker.pending()
            or broker.client.xlen(broker.stream)
        ):
            raise RuntimeError(record)
        return {
            "task_id": task.id,
            "terminated_pid": first.pid,
            "starts": starts,
            "pending": broker.pending(),
            "lease_ms": broker.lease_ms,
            "recovery_seconds": round(monotonic() - start, 3),
            "outcome": record,
        }
    finally:
        for proc in (first, second):
            if proc.is_alive():
                proc.terminate()
                proc.join(5)
        keys = list(broker.client.scan_iter(match=broker.prefix + ":*"))
        if keys:
            broker.client.delete(*keys)


if __name__ == "__main__":
    report = verify()
    print(json.dumps(report, indent=2))
