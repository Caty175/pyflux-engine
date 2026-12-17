from collections.abc import Callable
from inspect import isasyncgenfunction
from typing import Any, TypeVar

Function = Callable[..., Any]
F = TypeVar("F", bound=Function)


class TaskRegistry:
    def __init__(self) -> None:
        self._functions: dict[str, Function] = {}

    def register(self, function: F) -> F:
        if isasyncgenfunction(function):
            raise TypeError("Async generators are unsupported")
        name = function.__name__
        if name in self._functions:
            raise ValueError(f"Task already registered: {name}")
        self._functions[name] = function
        return function

    def resolve(self, name: str) -> Function:
        return self._functions[name]
