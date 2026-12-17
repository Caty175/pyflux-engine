from threading import Lock


class _Node[K, V]:
    __slots__ = ("key", "next", "prev", "value")

    def __init__(self, key: K, value: V):
        self.key, self.value = key, value
        self.prev: _Node[K, V] | None = None
        self.next: _Node[K, V] | None = None


class LRUCache[K, V]:
    """Thread-safe fixed capacity cache. Head is most recently used."""

    def __init__(self, capacity: int):
        if type(capacity) is not int or capacity < 1:
            raise ValueError("capacity must be a positive integer")
        self._capacity = capacity
        self._nodes: dict[K, _Node[K, V]] = {}
        self._head: _Node[K, V] | None = None
        self._tail: _Node[K, V] | None = None
        self._lock = Lock()

    def __len__(self) -> int:
        with self._lock:
            return len(self._nodes)

    def _unlink(self, node: _Node[K, V]) -> None:
        if node.prev:
            node.prev.next = node.next
        else:
            self._head = node.next
        if node.next:
            node.next.prev = node.prev
        else:
            self._tail = node.prev

    def _prepend(self, node: _Node[K, V]) -> None:
        node.next, node.prev = self._head, None
        if self._head:
            self._head.prev = node
        else:
            self._tail = node
        self._head = node

    def get(self, key: K, default: V | None = None) -> V | None:
        with self._lock:
            node = self._nodes.get(key)
            if node is None:
                return default
            self._unlink(node)
            self._prepend(node)
            return node.value

    def put(self, key: K, value: V) -> None:
        with self._lock:
            node = self._nodes.get(key)
            if node:
                node.value = value
                self._unlink(node)
            else:
                if len(self._nodes) == self._capacity:
                    victim = self._tail
                    assert victim is not None
                    self._unlink(victim)
                    del self._nodes[victim.key]
                node = self._nodes[key] = _Node(key, value)
            self._prepend(node)
