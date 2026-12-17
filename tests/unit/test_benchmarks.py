"""Run with pytest --benchmark-only for a short comparison."""

import pytest

from pyflux.algorithms.heap import BinaryHeap, SortedQueue


@pytest.mark.benchmark(group="priority-insertion", max_time=0.3)
@pytest.mark.parametrize("queue_type", [SortedQueue, BinaryHeap])
def test_priority_insertion(benchmark, queue_type):
    entries = [(i % 17, -i, str(i)) for i in range(2000)]

    def insert():
        queue = queue_type()
        for entry in entries:
            queue.push(entry)
        return queue

    queue = benchmark(insert)
    assert [queue.pop() for _ in entries] == sorted(entries, reverse=True)
