from collections import deque
from collections.abc import Iterable, Mapping


class CycleError(ValueError):
    """The graph cannot be scheduled because it contains a cycle."""


class DependencyGraph:
    """Kahn's algorithm with edges directed from prerequisite to dependent."""

    def __init__(self, dependencies: Mapping[str, Iterable[str]]) -> None:
        self.children: dict[str, list[str]] = {key: [] for key in dependencies}
        self.degree: dict[str, int] = {}
        for key, parents in dependencies.items():
            if isinstance(parents, str):
                raise TypeError("Expected a collection of prerequisite names")
            unique = dict.fromkeys(parents)
            self.degree[key] = len(unique)
            for parent in unique:
                if parent not in self.children:
                    raise ValueError(f"{key} requires unknown step {parent}")
                self.children[parent].append(key)

    def order(self) -> list[str]:
        degree = self.degree.copy()
        ready = deque(key for key, n in degree.items() if not n)
        result = []
        while ready:
            key = ready.popleft()
            result.append(key)
            for child in self.children[key]:
                degree[child] -= 1
                if not degree[child]:
                    ready.append(child)
        if len(result) != len(degree):
            blocked = [key for key, n in degree.items() if n]
            raise CycleError(f"Cycle blocks steps: {blocked}")
        return result


def topological_sort(dependencies: Mapping[str, Iterable[str]]) -> list[str]:
    return DependencyGraph(dependencies).order()
