"""Compare PyFlux execution modes using identical batches and rotated trial order."""

import argparse
import asyncio
import csv
import os
import sys
from pathlib import Path
from statistics import median
from time import perf_counter, sleep

from pyflux import PyFlux

MODES = ("sequential", "asyncio", "thread", "process")
JOBS = 8
TERMS = 2_000_000


async def async_io():
    await asyncio.sleep(0.1)


def blocking_io():
    sleep(0.1)


def cpu():
    return sum(i * i for i in range(TERMS))


async def async_cpu():
    # Deliberately run the same Python loop on the event loop without offloading.
    return cpu()


async def measure(workload, mode):
    app = PyFlux()
    if workload == "io":
        fn = async_io if mode == "asyncio" else blocking_io
        expected = None
    else:
        fn = async_cpu if mode == "asyncio" else cpu
        expected = TERMS * (TERMS - 1) * (2 * TERMS - 1) // 6
    app.task(fn)
    for _ in range(JOBS):
        app.submit(fn.__name__)
    start = perf_counter()
    if mode == "sequential":
        tasks = app.run_all()
    else:
        tasks = await app.run_concurrent(
            4, executor="process" if mode == "process" else "thread"
        )
    elapsed = perf_counter() - start
    if len(tasks) != JOBS or any(
        t.status != "SUCCESS" or t.result != expected for t in tasks
    ):
        raise RuntimeError(f"Incorrect {workload} output for {mode}: {tasks}")
    return elapsed


async def benchmark():
    rows = []
    for workload in ("io", "cpu"):
        for i in range(len(MODES)):
            for mode in MODES[i:] + MODES[:i]:
                seconds = await measure(workload, mode)
                rows.append((workload, mode, i + 1, seconds))
            print(f"{workload} round {i + 1} complete", file=sys.stderr, flush=True)
    return rows


def summarize(rows):
    for workload in ("io", "cpu"):
        times = {
            mode: median(row[3] for row in rows if row[:2] == (workload, mode))
            for mode in MODES
        }
        for mode, seconds in times.items():
            yield (
                workload,
                mode,
                f"{seconds:.6f}",
                f"{times['sequential'] / seconds:.3f}",
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--save", action="store_true", help="Refresh execution reports")
    args = parser.parse_args()
    rows = asyncio.run(benchmark())
    summary = [("Workload", "Mode", "Median_seconds", "Speedup"), *summarize(rows)]
    csv.writer(sys.stdout, lineterminator="\n").writerows(summary)
    if args.save:
        reports = Path(
            os.getenv("PYFLUX_REPORTS", Path(__file__).resolve().parents[1] / "reports")
        )
        reports.mkdir(exist_ok=True)
        with (reports / "execution.csv").open("w", newline="", encoding="utf-8") as out:
            csv.writer(out).writerows(summary)
        with (reports / "execution_trials.csv").open(
            "w", newline="", encoding="utf-8"
        ) as out:
            writer = csv.writer(out)
            writer.writerow(["Workload", "Mode", "Trial", "Seconds"])
            writer.writerows(rows)


if __name__ == "__main__":
    main()
