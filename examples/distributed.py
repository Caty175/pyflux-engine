import json
from collections import Counter
from time import monotonic, sleep

from pyflux.broker.redis import RedisBroker
from pyflux.demo import app


def run(broker: RedisBroker, total: int = 1000) -> dict:
    tasks = [app.submit("square", i, priority=i % 10) for i in range(total)]
    if app.publish_ready(broker) != total:
        raise RuntimeError("Incomplete dispatch")
    counts = Counter()
    pids = {}
    deadline = monotonic() + 60
    for i, task in enumerate(tasks):
        while (record := broker.result(task.id)) is None:
            if monotonic() > deadline:
                raise TimeoutError(f"Waiting for {task.id}. Check worker logs.")
            sleep(0.02)
        if record["status"] != "SUCCESS" or record["result"] != i * i:
            raise RuntimeError(record)
        counts[record["worker"]] += 1
        if pids.setdefault(record["worker"], record["pid"]) != record["pid"]:
            raise RuntimeError("Worker PID changed during run")
    return {
        "verified": total,
        "workers": dict(counts),
        "pids": pids,
        "pending": broker.pending(),
        "stream_length": broker.client.xlen(broker.stream),
    }


if __name__ == "__main__":
    print(json.dumps(run(RedisBroker()), indent=2))
