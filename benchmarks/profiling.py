"""Profile the local submission and dispatch path in independent passes."""

import argparse
import cProfile
import gc
import json
import platform
import pstats
import tracemalloc
from pathlib import Path
from statistics import median
from time import perf_counter

from pyflux import PyFlux

COUNT = 10000


def batch():
    app = PyFlux()
    app.task(abs)
    for i in range(COUNT):
        app.submit("abs", -i, priority=i % 10)
    return app.run_all()


def validate(tasks):
    expected = sorted(range(COUNT), key=lambda i: -(i % 10))
    if [t.result for t in tasks] != expected:
        raise RuntimeError("Unexpected results or dispatch order")


def profile():
    validate(batch())
    seconds = []
    for _ in range(7):
        gc.collect()
        start = perf_counter()
        tasks = batch()
        seconds.append(perf_counter() - start)
        validate(tasks)
        del tasks
    profiler = cProfile.Profile()
    validate(profiler.runcall(batch))
    stats = pstats.Stats(profiler).strip_dirs()
    top = sorted(stats.stats.items(), key=lambda item: -item[1][2])[:10]
    gc.collect()
    tracemalloc.start()
    tasks = batch()
    retained, peak = tracemalloc.get_traced_memory()
    snapshot = tracemalloc.take_snapshot()
    tracemalloc.stop()
    validate(tasks)
    return {
        "python": platform.python_version(),
        "system": platform.system(),
        "tasks": COUNT,
        "seconds": seconds,
        "median_seconds": median(seconds),
        "peak_bytes": peak,
        "retained_with_results": retained,
        "cpu": [
            {
                "function": f"{file}:{line} {fn}",
                "calls": values[1],
                "self_seconds": values[2],
            }
            for (file, line, fn), values in top
        ],
        "allocations": [
            {"file": Path(item.traceback[0].filename).name, "bytes": item.size}
            for item in snapshot.statistics("filename")[:8]
        ],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--save", type=Path)
    args = parser.parse_args()
    data = json.dumps(profile(), indent=2)
    print(data)
    if args.save:
        args.save.parent.mkdir(parents=True, exist_ok=True)
        args.save.write_text(data + "\n", encoding="utf-8")
