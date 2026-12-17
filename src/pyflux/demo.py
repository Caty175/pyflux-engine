"""Minimal registered tasks for the packaged worker demo."""

from . import PyFlux

app = PyFlux()


@app.task
def square(value: int) -> int:
    return value * value
