"""Cross-check the saved benchmark summaries against their raw samples."""

import csv
import json
import os
from pathlib import Path
from statistics import mean, median

REPORTS = Path(
    os.getenv("PYFLUX_REPORTS", Path(__file__).resolve().parents[1] / "reports")
)


def read(name):
    with (REPORTS / name).open(encoding="utf-8", newline="") as src:
        return list(csv.DictReader(src))


def check_scheduling():
    rows = read("scheduling.csv")
    trials = read("scheduling_trials.csv")
    assert len(trials) == 54
    assert [int(row["Tasks"]) for row in rows] == [10, 100, 1000, 5000, 10000, 50000]
    for row in rows:
        batch = [t for t in trials if t["Tasks"] == row["Tasks"]]
        assert sorted(int(t["Trial"]) for t in batch) == list(range(1, 10))
        for key in ("Sorted_ms", "Original_heap_ms", "Heap_ms"):
            assert median(float(t[key]) for t in batch) == float(row[key])
        assert round(float(row["Sorted_ms"]) / float(row["Heap_ms"]), 3) == float(
            row["List_over_heap"]
        )


def check_scalability():
    rows = read("scalability.csv")
    assert [int(row["workers"]) for row in rows] == [1, 2, 4, 8]
    for row in rows:
        n = int(row["workers"])
        times = [float(r["latency_ms"]) for r in read(f"latency_{n}.csv")]
        assert len(times) == int(row["tasks"]) == 10000
        assert times == sorted(times) and times[0] > 0
        assert round(mean(times), 2) == float(row["mean_ms"])
        assert round(times[9499], 2) == float(row["p95_ms"])
        assert round(times[-1] / 1000, 4) == float(row["seconds"])
        assert round(10000000 / times[-1], 2) == float(row["tasks_per_s"])
        counts = json.loads(row["distribution"])
        assert (
            len(counts) == n
            and min(counts.values()) > 0
            and sum(counts.values()) == len(times)
        )
        assert float(row["cpu_pct"]) > 0 and float(row["peak_rss_mib"]) > 0
        assert 0 <= float(row["failure_pct"]) <= 100


def check_execution():
    rows = read("execution.csv")
    trials = read("execution_trials.csv")
    assert len(trials) == 32 and len(rows) == 8
    for workload in ("io", "cpu"):
        for mode in ("sequential", "asyncio", "thread", "process"):
            samples = [
                r for r in trials if r["Workload"] == workload and r["Mode"] == mode
            ]
            assert sorted(int(r["Trial"]) for r in samples) == [1, 2, 3, 4]
            elapsed = median(float(r["Seconds"]) for r in samples)
            if mode == "sequential":
                reference = elapsed
            (row,) = [
                r for r in rows if r["Workload"] == workload and r["Mode"] == mode
            ]
            assert round(elapsed, 6) == float(row["Median_seconds"])
            assert round(reference / elapsed, 3) == float(row["Speedup"])


def check_cache():
    rows = read("cache.csv")
    trials = read("cache_trials.csv")
    assert len(rows) == 6 and len(trials) == 36
    assert {(r["Workload"], int(r["Capacity"])) for r in rows} == {
        (w, c) for w in ("hits", "mixed") for c in (16, 256, 4096)
    }
    for row in rows:
        batch = [
            r
            for r in trials
            if r["Workload"] == row["Workload"] and r["Capacity"] == row["Capacity"]
        ]
        assert sorted(int(r["Trial"]) for r in batch) == list(range(1, 7))
        naive, lru = (
            median(float(r[key]) for r in batch) for key in ("List_ms", "LRU_ms")
        )
        assert round(naive, 4) == float(row["List_ms"])
        assert round(lru, 4) == float(row["LRU_ms"])
        assert round(naive / lru, 3) == float(row["List_over_LRU"])


def check_recovery():
    rows = read("recovery.csv")
    trials = read("recovery_trials.csv")
    assert [int(r["lease_ms"]) for r in rows] == [1500, 15000]
    assert len(trials) == len({t["task_id"] for t in trials}) == 6
    phases = ("detect_claim_ms", "new_lease_ms", "execute_ack_ms")
    for trial in trials:
        assert trial["status"] == "SUCCESS" and trial["result"] == "12345"
        assert trial["pending"] == "0" and trial["starts"] == "2"
        assert all(float(trial[key]) > 0 for key in phases)
        assert (
            abs(sum(float(trial[key]) for key in phases) - float(trial["total_ms"]))
            < 1e-6
        )
    for row in rows:
        batch = [t for t in trials if t["lease_ms"] == row["lease_ms"]]
        assert int(row["trials"]) == 3
        assert sorted(int(t["trial"]) for t in batch) == [1, 2, 3]
        for key in (*phases, "total_ms"):
            assert round(median(float(t[key]) for t in batch), 3) == float(row[key])


if __name__ == "__main__":
    check_scheduling()
    check_scalability()
    check_execution()
    check_cache()
    check_recovery()
    print(
        "Verified 54 scheduling trials, 40,000 latency samples, 32 execution trials, 36 cache pairs and 6 recoveries."
    )
