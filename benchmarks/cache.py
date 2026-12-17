import argparse
import csv
import os
import sys
from collections import OrderedDict
from pathlib import Path
from random import Random
from statistics import median
from time import perf_counter

from pyflux import LRUCache


class ListCache:
    def __init__(self, capacity):
        self.capacity = capacity
        self.keys = []
        self.values = {}

    def put(self, key, value):
        if key in self.values:
            self.keys.remove(key)
        elif len(self.keys) == self.capacity:
            del self.values[self.keys.pop(0)]
        self.keys.append(key)
        self.values[key] = value

    def get(self, key):
        if key in self.values:
            self.keys.remove(key)
            self.keys.append(key)
        return self.values.get(key)


SIZES = (16, 256, 4096)
OPERATIONS = 10000
REPORTS = Path(
    os.getenv("PYFLUX_REPORTS", Path(__file__).resolve().parents[1] / "reports")
)


def workload(size, kind):
    rng = Random(42)
    if kind == "hits":
        return [(rng.randrange(size), None) for _ in range(OPERATIONS)]
    return [
        (rng.randrange(size * 2), size + i if i % 10 < 3 else None)
        for i in range(OPERATIONS)
    ]


def reference(size, operations):
    state = OrderedDict((i, i) for i in range(size))
    reads = []
    for key, value in operations:
        if value is None:
            reads.append(state.get(key))
            if key in state:
                state.move_to_end(key)
        else:
            state[key] = value
            state.move_to_end(key)
            if len(state) > size:
                state.popitem(last=False)
    return reads, [state.get(key) for key in range(size * 2)]


def measure(kind, size, operations, expected):
    cache = kind(size)
    for i in range(size):
        cache.put(i, i)
    reads = []
    start = perf_counter()
    for key, value in operations:
        if value is None:
            reads.append(cache.get(key))
        else:
            cache.put(key, value)
    elapsed = (perf_counter() - start) * 1000
    state = [cache.get(key) for key in range(size * 2)]
    if (reads, state) != expected:
        raise RuntimeError(f"Incorrect results from {kind.__name__}")
    return elapsed


def benchmark():
    for label in ("hits", "mixed"):
        for size in SIZES:
            ops = workload(size, label)
            expected = reference(size, ops)
            classes = (ListCache, LRUCache)
            for cls in classes:
                measure(cls, size, ops, expected)
            for i in range(6):
                order = classes if i % 2 == 0 else classes[::-1]
                times = {cls: measure(cls, size, ops, expected) for cls in order}
                yield label, size, i + 1, times[ListCache], times[LRUCache]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--save", action="store_true")
    args = parser.parse_args()
    rows = list(benchmark())
    summary = [("Workload", "Capacity", "List_ms", "LRU_ms", "List_over_LRU")]
    for label in ("hits", "mixed"):
        for size in SIZES:
            trials = [r for r in rows if r[:2] == (label, size)]
            naive = median(t[3] for t in trials)
            lru = median(t[4] for t in trials)
            summary.append(
                (label, size, round(naive, 4), round(lru, 4), round(naive / lru, 3))
            )
    csv.writer(sys.stdout, lineterminator="\n").writerows(summary)
    if args.save:
        REPORTS.mkdir(exist_ok=True)
        with (REPORTS / "cache.csv").open("w", encoding="utf-8", newline="") as out:
            csv.writer(out).writerows(summary)
        with (REPORTS / "cache_trials.csv").open(
            "w", encoding="utf-8", newline=""
        ) as out:
            writer = csv.writer(out)
            writer.writerow(["Workload", "Capacity", "Trial", "List_ms", "LRU_ms"])
            writer.writerows(rows)


if __name__ == "__main__":
    main()
