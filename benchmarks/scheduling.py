"""Compare total insertion time on the same priority stream in each trial."""

import argparse
import csv
import os
import sys
from pathlib import Path
from random import Random
from statistics import median
from time import perf_counter_ns

from pyflux.algorithms.heap import BinaryHeap, SortedQueue


class OriginalHeap(BinaryHeap):
    """Snapshot of the original swap-based insertion for paired comparisons."""

    def push(self, entry):
        self.items.append(entry)
        self.sift_up(len(self.items) - 1)

    def sift_up(self, index):
        a = self.items
        while index:
            parent = (index - 1) // 2
            if a[parent] >= a[index]:
                break
            a[parent], a[index] = a[index], a[parent]
            index = parent


QUEUES = (SortedQueue, OriginalHeap, BinaryHeap)
SIZES = (10, 100, 1000, 5000, 10000, 50000)


def measure(queue_type, entries, expected):
    queue = queue_type()
    start = perf_counter_ns()
    for entry in entries:
        queue.push(entry)
    elapsed = perf_counter_ns() - start
    # Check every result outside the timed region, including FIFO ties.
    if any(queue.pop() != item for item in expected) or queue.pop() is not None:
        raise RuntimeError(f"Incorrect dispatch order in {queue_type.__name__}")
    return elapsed / 1e6


def benchmark(sizes=SIZES, rounds=9):
    rng = Random(42)
    data = [(rng.randint(1, 10), -i, str(i)) for i in range(max(sizes))]
    for n in sizes:
        entries = data[:n]
        expected = sorted(entries, reverse=True)
        for kind in QUEUES:
            measure(kind, entries, expected)
        for trial in range(rounds):
            # Rotate which implementation goes first to limit ordering effects.
            offset = trial % len(QUEUES)
            times = {
                kind: measure(kind, entries, expected)
                for kind in QUEUES[offset:] + QUEUES[:offset]
            }
            yield (n, trial + 1, *(times[kind] for kind in QUEUES))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--save", action="store_true", help="Update scheduling CSVs in reports/"
    )
    args = parser.parse_args()
    rows = list(benchmark())
    summary = [["Tasks", "Sorted_ms", "Original_heap_ms", "Heap_ms", "List_over_heap"]]
    for n in SIZES:
        samples = [row for row in rows if row[0] == n]
        times = [median(row[i] for row in samples) for i in (2, 3, 4)]
        summary.append([n, *(f"{t:.6f}" for t in times), f"{times[0] / times[2]:.3f}"])
    csv.writer(sys.stdout, lineterminator="\n").writerows(summary)
    if args.save:
        reports = Path(
            os.getenv("PYFLUX_REPORTS", Path(__file__).resolve().parents[1] / "reports")
        )
        reports.mkdir(exist_ok=True)
        with (reports / "scheduling_trials.csv").open(
            "w", newline="", encoding="utf-8"
        ) as out:
            writer = csv.writer(out)
            writer.writerow(
                ["Tasks", "Trial", "Sorted_ms", "Original_heap_ms", "Heap_ms"]
            )
            writer.writerows(rows)
        with (reports / "scheduling.csv").open(
            "w", newline="", encoding="utf-8"
        ) as out:
            csv.writer(out).writerows(summary)


if __name__ == "__main__":
    main()
