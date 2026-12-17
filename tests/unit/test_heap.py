import heapq

from hypothesis import given
from hypothesis import strategies as st

from pyflux.algorithms.heap import BinaryHeap


@given(st.lists(st.integers(-10, 10), min_size=1, max_size=200))
def test_heap_matches_heapq_after_removal(priorities):
    queue = BinaryHeap()
    oracle = []
    for i, priority in enumerate(priorities):
        queue.push((priority, -i, str(i)))
        heapq.heappush(oracle, (-priority, i))
    victim = len(priorities) // 2
    queue.remove((priorities[victim], -victim, str(victim)))
    while oracle:
        negative, i = heapq.heappop(oracle)
        if i != victim:
            assert queue.pop() == (-negative, -i, str(i))
    assert queue.pop() is None


def test_remove_moves_last_entry_above_smaller_parent():
    queue = BinaryHeap()
    for score in [10, 4, 9, 3, 2, 8]:
        queue.push((score, 0, ""))
    queue.remove((3, 0, ""))
    assert queue.items[1][0] == 8


def test_heap_monotone_and_tied_insertions():
    for priorities in (range(256), reversed(range(256)), [5] * 256):
        queue = BinaryHeap()
        entries = [(p, -i, str(i)) for i, p in enumerate(priorities)]
        for entry in entries:
            queue.push(entry)
        assert [queue.pop() for _ in entries] == sorted(entries, reverse=True)
        assert queue.pop() is None
