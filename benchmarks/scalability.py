"""Measure a preloaded Redis backlog using real, independently spawned workers."""

import argparse
import csv
import json
import os
from collections import Counter
from math import ceil
from multiprocessing import get_context
from pathlib import Path
from statistics import mean
from time import perf_counter, sleep
from uuid import uuid4

import psutil

from pyflux import PyFlux, Task
from pyflux.broker.redis import RedisBroker
from pyflux.workers.redis_worker import serve

REPORTS = Path(
    os.getenv("PYFLUX_REPORTS", Path(__file__).resolve().parents[1] / "reports")
)
app = PyFlux()


@app.task
def square(value):
    return value * value


def worker(queue, name, gate, timestamps, count):
    class TimedBroker(RedisBroker):
        def receive(self, name):
            gate.wait()
            return super().receive(name)

        def finish(self, delivery, task):
            accepted = super().finish(delivery, task)
            if accepted:
                timestamps[task.args[0]] = perf_counter()
                with count.get_lock():
                    count.value += 1
            return accepted

    serve(app, TimedBroker(queue=queue), name)


def cpu_time(processes):
    times = [p.cpu_times() for p in processes]
    return sum(t.user + t.system for t in times)


def validate(records, workers):
    counts = Counter()
    failures = 0
    for i, raw in enumerate(records):
        if not raw:
            raise RuntimeError(f"Missing result {i}")
        result = json.loads(raw)
        name = result["worker"]
        if workers.get(name) != result["pid"]:
            raise RuntimeError("Unexpected worker identity")
        counts[name] += 1
        failures += result["status"] != "SUCCESS" or result["result"] != i * i
    if set(counts) != set(workers):
        raise RuntimeError("Some workers did not execute any tasks")
    return failures, dict(sorted(counts.items()))


def run(n, total):
    queue = "scale-" + uuid4().hex
    broker = RedisBroker(queue=queue)
    ctx = get_context("spawn")
    gate = ctx.Event()
    stamps = ctx.RawArray("d", total)
    count = ctx.Value("i", 0)
    children = {}
    try:
        broker.setup()
        jobs = [Task("square", (i,)) for i in range(total)]
        # Use production publication scripts, pipelined only during setup.
        producer = RedisBroker(queue=queue)
        with broker.client.pipeline(transaction=False) as pipe:
            producer.client = pipe
            for i, task in enumerate(jobs, 1):
                producer.publish(task)
                if i % 500 == 0:
                    pipe.execute()
            pipe.execute()
        if broker.client.xlen(broker.stream) != total:
            raise RuntimeError("Incomplete workload")
        for index in range(n):
            name = f"worker-{index + 1}"
            child = ctx.Process(target=worker, args=(queue, name, gate, stamps, count))
            child.start()
            children[name] = child
        deadline = perf_counter() + 60
        keys = [f"{broker.prefix}:worker:{name}" for name in children]
        while not all(broker.client.mget(keys)):
            if perf_counter() > deadline or not all(
                c.is_alive() for c in children.values()
            ):
                raise RuntimeError("Worker startup failed")
            sleep(0.05)
        processes = [psutil.Process(c.pid) for c in children.values()]
        before = cpu_time(processes)
        start = perf_counter()
        gate.set()
        peak = 0
        while True:
            peak = max(peak, sum(p.memory_info().rss for p in processes))
            if count.value >= total:
                break
            if perf_counter() - start > 600 or not all(
                c.is_alive() for c in children.values()
            ):
                raise RuntimeError(f"Stopped after {count.value} acknowledgements")
            sleep(0.05)
        cpu = cpu_time(processes) - before
        latency = sorted((stamp - start) * 1000 for stamp in stamps)
        elapsed = latency[-1] / 1000
        if latency[0] < 0 or broker.pending() or broker.client.xlen(broker.stream):
            raise RuntimeError("Incomplete or duplicate delivery")
        records = broker.client.mget(
            [f"{broker.prefix}:result:{task.id}" for task in jobs]
        )
        failures, distribution = validate(
            records, {k: p.pid for k, p in children.items()}
        )
        return {
            "workers": n,
            "tasks": total,
            "seconds": round(elapsed, 4),
            "tasks_per_s": round(total / elapsed, 2),
            "mean_ms": round(mean(latency), 2),
            "p95_ms": round(latency[ceil(total * 0.95) - 1], 2),
            "cpu_pct": round(100 * cpu / elapsed, 2),
            "peak_rss_mib": round(peak / 2**20, 2),
            "failure_pct": round(100 * failures / total, 5),
            "distribution": json.dumps(distribution),
        }, latency
    finally:
        for child in children.values():
            if child.is_alive():
                child.terminate()
            child.join(5)
        keys = list(broker.client.scan_iter(match=broker.prefix + ":*"))
        for i in range(0, len(keys), 500):
            broker.client.delete(*keys[i : i + 500])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--save", action="store_true")
    args = parser.parse_args()
    if args.smoke and args.save:
        parser.error("Smoke runs cannot overwrite reports")
    rows = []
    for n in (1, 2) if args.smoke else (1, 2, 4, 8):
        row, latencies = run(n, 100 if args.smoke else 10000)
        print(row, flush=True)
        rows.append(row)
        if args.save:
            REPORTS.mkdir(exist_ok=True)
            with (REPORTS / "scalability.csv").open(
                "w", encoding="utf-8", newline=""
            ) as out:
                writer = csv.DictWriter(out, fieldnames=list(row))
                writer.writeheader()
                writer.writerows(rows)
            with (REPORTS / f"latency_{n}.csv").open(
                "w", encoding="utf-8", newline=""
            ) as out:
                out.write("latency_ms\n")
                out.writelines(f"{ms:.6f}\n" for ms in latencies)


if __name__ == "__main__":
    main()
