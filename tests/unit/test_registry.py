import pytest

from pyflux import PyFlux


def test_duplicate_and_unknown_names():
    app = PyFlux()

    def example():
        return 1

    assert app.task(example) is example
    with pytest.raises(ValueError):
        app.task(example)
    other = PyFlux()
    with pytest.raises(KeyError):
        other.submit("example")
    assert other.run_all() == []


def test_reject_async_generator():
    async def example():
        yield 1

    with pytest.raises(TypeError):
        PyFlux().task(example)
