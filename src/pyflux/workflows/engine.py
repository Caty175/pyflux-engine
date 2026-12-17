from collections import deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from ..algorithms.topological_sort import DependencyGraph
from ..core.registry import Function
from ..core.task import Task


@dataclass(frozen=True)
class Step:
    name: str
    requires: tuple[str, ...] = ()
    args: tuple[Any, ...] = ()
    kwargs: dict[str, Any] = field(default_factory=dict)
    pass_inputs: bool = False


class Workflow:
    """Validated, single-run graph. Only the event loop mutates this state."""

    def __init__(self, steps: Mapping[str, Step], resolve: Callable[[str], Function]):
        self.steps = dict(steps)
        self.graph = DependencyGraph(
            {key: step.requires for key, step in self.steps.items()}
        )
        order = self.graph.order()
        self.functions = {key: resolve(self.steps[key].name) for key in order}
        self.tasks = {
            key: Task(step.name, step.args, step.kwargs.copy())
            for key, step in self.steps.items()
        }
        self.keys = {task.id: key for key, task in self.tasks.items()}
        self.remaining = self.graph.degree.copy()
        self.ready = deque(key for key in order if not self.remaining[key])
        for step in self.steps.values():
            if step.pass_inputs and "inputs" in step.kwargs:
                raise ValueError("inputs is reserved when pass_inputs is set")

    def claim(self) -> tuple[Task, Function] | None:
        if not self.ready:
            return None
        key = self.ready.popleft()
        step, task = self.steps[key], self.tasks[key]
        if step.pass_inputs:
            task.kwargs["inputs"] = {
                parent: self.tasks[parent].result for parent in step.requires
            }
        return task, self.functions[key]

    def complete(self, task: Task) -> None:
        # Iterative propagation keeps deep failure chains off the Python stack.
        done = [self.keys[task.id]]
        while done:
            key = done.pop()
            for child in self.graph.children[key]:
                self.remaining[child] -= 1
                if self.remaining[child]:
                    continue
                failed = [
                    p
                    for p in self.steps[child].requires
                    if self.tasks[p].status != "SUCCESS"
                ]
                if failed:
                    self.tasks[child].status = "SKIPPED"
                    self.tasks[child].error = f"Unsuccessful prerequisites: {failed}"
                    done.append(child)
                else:
                    self.ready.append(child)
