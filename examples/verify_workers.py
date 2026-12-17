import json
import subprocess
import sys
from time import monotonic, sleep
from uuid import uuid4

from examples.distributed import run
from pyflux.broker.redis import RedisBroker


def verify():
    queue = "verify-" + uuid4().hex
    broker = RedisBroker(queue=queue)
    names = [f"worker-{i}" for i in range(1, 4)]
    workers = []
    try:
        for name in names:
            workers.append(
                subprocess.Popen(
                    [
                        sys.executable,
                        "-m",
                        "pyflux.cli",
                        "worker",
                        "start",
                        "--name",
                        name,
                        "--queue",
                        queue,
                    ],
                    stdout=subprocess.DEVNULL,
                )
            )
        deadline = monotonic() + 30
        while not all(
            broker.client.exists(f"{broker.prefix}:worker:{name}") for name in names
        ):
            if any(p.poll() is not None for p in workers) or monotonic() > deadline:
                raise RuntimeError("Workers failed to start")
            sleep(0.1)
        expected = {
            name: int(broker.client.get(f"{broker.prefix}:worker:{name}"))
            for name in names
        }
        report = run(broker)
        if (
            report["pids"] != expected
            or len(set(expected.values())) != 3
            or set(report["workers"]) != set(names)
            or report["pending"]
            or report["stream_length"]
        ):
            raise RuntimeError(report)
        return report
    finally:
        for worker in workers:
            worker.terminate()
            worker.wait(timeout=10)
        keys = list(broker.client.scan_iter(match=broker.prefix + ":*"))
        if keys:
            broker.client.delete(*keys)


if __name__ == "__main__":
    print(json.dumps(verify(), indent=2))
