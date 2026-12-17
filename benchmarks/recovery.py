"""Time real worker crashes on fresh Redis queues using the invoice demo."""

import argparse
import csv
import os
from multiprocessing import get_context
from pathlib import Path
from statistics import median
from time import perf_counter, sleep
from uuid import uuid4

from examples.verify_recovery import app
from pyflux.broker.redis import RedisBroker
from pyflux.broker.transitions import ACQUIRE
from pyflux.workers.redis_worker import serve

REPORTS = Path(
    os.getenv("PYFLUX_REPORTS", Path(__file__).resolve().parents[1] / "reports")
)


def worker(queue, name, lease, stamps):
    class TimedBroker(RedisBroker):
        def _lease(self, script, delivery):
            if script == ACQUIRE:
                # With one pending entry and no new work this follows XAUTOCLAIM.
                stamps[0] = perf_counter()
            accepted = super()._lease(script, delivery)
            if script == ACQUIRE and accepted:
                stamps[1] = perf_counter()
            return accepted

        def finish(self, delivery, task):
            accepted = super().finish(delivery, task)
            if accepted:
                stamps[2] = perf_counter()
            return accepted

    serve(app, TimedBroker(queue=queue, lease_ms=lease), name)


def trial(lease, number):
    queue = "recovery-" + uuid4().hex
    broker = RedisBroker(queue=queue, lease_ms=lease)
    ctx = get_context("spawn")
    stamps = ctx.RawArray("d", 3)
    original = ctx.Process(target=worker, args=(queue, "original", lease, stamps))
    replacement = ctx.Process(target=worker, args=(queue, "replacement", lease, stamps))
    try:
        task = app.submit("invoice", queue, 12345)
        app.publish_ready(broker)
        original.start()
        deadline = perf_counter() + 30
        while not broker.client.exists(broker.prefix + ":starts"):
            if not original.is_alive() or perf_counter() > deadline:
                raise RuntimeError("Invoice did not start")
            sleep(0.01)
        original.terminate()
        original.join(5)
        start = perf_counter()
        if original.is_alive() or broker.pending() != 1 or broker.result(task.id):
            raise RuntimeError("Expected exactly one interrupted invoice")
        replacement.start()
        while not stamps[2]:
            if not replacement.is_alive() or perf_counter() - start > lease / 1000 + 30:
                raise RuntimeError("Recovery timed out")
            sleep(0.01)
        record = broker.result(task.id)
        starts = int(broker.client.get(broker.prefix + ":starts"))
        pending = broker.pending()
        if (
            not record
            or record["pid"] != replacement.pid
            or record["status"] != "SUCCESS"
            or record["result"] != 12345
            or starts != 2
            or pending
            or broker.client.xlen(broker.stream)
            or not start < stamps[0] <= stamps[1] <= stamps[2]
        ):
            raise RuntimeError(f"Invalid recovery: {record}")
        return {
            "lease_ms": lease,
            "trial": number,
            "task_id": task.id,
            "original_pid": original.pid,
            "replacement_pid": replacement.pid,
            "detect_claim_ms": (stamps[0] - start) * 1000,
            "new_lease_ms": (stamps[1] - stamps[0]) * 1000,
            "execute_ack_ms": (stamps[2] - stamps[1]) * 1000,
            "total_ms": (stamps[2] - start) * 1000,
            "starts": starts,
            "pending": pending,
            "status": record["status"],
            "result": record["result"],
        }
    finally:
        for child in (original, replacement):
            if child.is_alive():
                child.terminate()
                child.join(5)
        keys = list(broker.client.scan_iter(match=broker.prefix + ":*"))
        if keys:
            broker.client.delete(*keys)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--save", action="store_true")
    args = parser.parse_args()
    rows = []
    summary = []
    for lease in (1500, 15000):
        batch = []
        for number in range(1, 4):
            row = trial(lease, number)
            print(row, flush=True)
            batch.append(row)
        rows.extend(batch)
        times = {
            key: round(median(r[key] for r in batch), 3)
            for key in ("detect_claim_ms", "new_lease_ms", "execute_ack_ms", "total_ms")
        }
        summary.append({"lease_ms": lease, "trials": len(batch), **times})
        print(summary[-1], flush=True)
    if args.save:
        REPORTS.mkdir(exist_ok=True)
        for filename, records in (
            ("recovery_trials.csv", rows),
            ("recovery.csv", summary),
        ):
            with (REPORTS / filename).open("w", encoding="utf-8", newline="") as out:
                writer = csv.DictWriter(out, fieldnames=list(records[0]))
                writer.writeheader()
                writer.writerows(records)


if __name__ == "__main__":
    main()
