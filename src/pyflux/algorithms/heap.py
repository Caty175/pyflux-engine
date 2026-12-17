from bisect import insort

# Higher scores win. Negated sequence numbers break ties in arrival order.
Entry = tuple[float, int, str]


class SortedQueue:
    def __init__(self) -> None:
        self.items: list[Entry] = []

    def push(self, entry: Entry) -> None:
        insort(self.items, entry)

    def pop(self) -> Entry | None:
        return self.items.pop() if self.items else None

    def remove(self, entry: Entry) -> None:
        self.items.remove(entry)


class BinaryHeap:
    def __init__(self) -> None:
        self.items: list[Entry] = []

    def push(self, entry: Entry) -> None:
        items = self.items
        index = len(items)
        items.append(entry)
        if index:
            parent = (index - 1) // 2
            if entry > items[parent]:
                items[index] = items[parent]
                self._fill_up(parent, entry)

    def sift_up(self, index: int) -> None:
        self._fill_up(index, self.items[index])

    def _fill_up(self, index: int, entry: Entry) -> None:
        """Fill an open slot by shifting smaller parents down one level."""
        items = self.items
        while index:
            parent = (index - 1) // 2
            if items[parent] >= entry:
                break
            items[index] = items[parent]
            index = parent
        items[index] = entry

    def sift_down(self, index: int) -> None:
        items = self.items
        size = len(items)
        entry = items[index]
        while (child := 2 * index + 1) < size:
            if child + 1 < size and items[child + 1] > items[child]:
                child += 1
            if entry >= items[child]:
                break
            items[index] = items[child]
            index = child
        items[index] = entry

    def pop(self) -> Entry | None:
        if not self.items:
            return None
        first = self.items[0]
        self._delete(0)
        return first

    def remove(self, entry: Entry) -> None:
        self._delete(self.items.index(entry))

    def _delete(self, index: int) -> None:
        last = self.items.pop()
        if index < len(self.items):
            self.items[index] = last
            if index and last > self.items[(index - 1) // 2]:
                self.sift_up(index)
            else:
                self.sift_down(index)
