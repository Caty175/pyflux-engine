from collections import OrderedDict

import pytest
from hypothesis import given
from hypothesis import strategies as st

from pyflux import CycleError, LRUCache, PyFlux, TokenBucket, topological_sort


def test_graph():
    assert topological_sort({}) == []
    graph = {
        "end": ["a", "b", "a"],
        "a": ["start"],
        "b": ["start"],
        "start": [],
        "other": [],
    }
    order = topological_sort(graph)
    assert set(order) == set(graph)
    assert all(
        order.index(parent) < order.index(child)
        for child, parents in graph.items()
        for parent in parents
    )
    chain = {str(i): [str(i - 1)] if i else [] for i in range(5000)}
    assert topological_sort(chain) == list(chain)


@pytest.mark.parametrize("graph", [{"x": ["x"]}, {"a": ["b"], "b": ["a"], "free": []}])
def test_cycles(graph):
    with pytest.raises(CycleError):
        topological_sort(graph)


def test_bad_reference():
    with pytest.raises(ValueError, match="unknown"):
        topological_sort({"a": ["b"]})
    with pytest.raises(TypeError):
        topological_sort({"a": "abc"})


@given(
    st.integers(1, 6),
    st.lists(
        st.tuples(st.integers(0, 9), st.one_of(st.none(), st.integers())), max_size=100
    ),
)
def test_lru(capacity, operations):
    cache = LRUCache(capacity)
    expected = OrderedDict()
    for key, value in operations:
        if value is None:
            assert cache.get(key) == expected.get(key)
            if key in expected:
                expected.move_to_end(key)
        else:
            cache.put(key, value)
            expected[key] = value
            expected.move_to_end(key)
            if len(expected) > capacity:
                expected.popitem(last=False)
        assert len(cache) == len(expected)
    for key in range(10):
        assert cache.get(key) == expected.get(key)


def test_lru_promotion():
    cache = LRUCache(2)
    cache.put("a", 1)
    cache.put("b", 2)
    assert cache.get("a") == 1
    cache.put("c", 3)
    assert cache.get("b", "miss") == "miss"
    cache.put("a", 4)
    cache.put("d", 5)
    assert cache.get("a") == 4
    assert cache.get("c") is None
    with pytest.raises(ValueError):
        LRUCache(0)


@pytest.mark.parametrize(
    ("rate", "capacity"),
    [(0, 1), (-1, 1), (float("nan"), 1), (float("inf"), 1), (1, 0)],
)
def test_bad_bucket(rate, capacity):
    with pytest.raises(ValueError):
        TokenBucket(rate, capacity)


def test_refill_and_burst():
    now = 0
    bucket = TokenBucket(2, 2, clock=lambda: now)
    assert bucket.try_acquire() and bucket.try_acquire()
    now = 0.25
    assert not bucket.try_acquire()
    now = 0.5
    assert bucket.try_acquire()
    now = 100
    assert [bucket.try_acquire() for _ in range(3)] == [True, True, False]


def test_due_order_and_tokens():
    now = 0
    app = PyFlux(clock=lambda: now, limiter=TokenBucket(1, clock=lambda: now))
    app.task(abs)
    future = app.submit("abs", 1, delay=4, priority=20)
    low = app.submit("abs", 2, delay=2)
    high = app.submit("abs", 3, delay=2, priority=10)
    assert app.run_next() is None
    now = 2
    assert app.run_all() == [high]
    now = 3
    assert app.run_all() == [low]
    now = 4
    assert app.run_next() is future
