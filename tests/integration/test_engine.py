from pyflux import PyFlux


def test_fifo_and_results():
    app = PyFlux()
    calls = []

    @app.task
    def greet(prefix, *, name):
        calls.append(first.status)
        return f"{prefix} {name}"

    @app.task
    def record():
        calls.append("record")

    first = app.submit("greet", "Hello", name="Ada")
    second = app.submit("record")
    assert first.id != second.id
    assert first.status == "PENDING"
    assert calls == []
    assert app.run_next() is first
    assert first.status == "SUCCESS"
    assert first.result == "Hello Ada"
    assert second.status == "PENDING"
    assert app.run_all() == [second]
    assert calls == ["RUNNING", "record"]
    assert second.status == "SUCCESS"
    assert second.result is None
    assert app.run_next() is None


def test_failure_does_not_stop_queue():
    app = PyFlux()

    @app.task
    def divide(n):
        return 10 / n

    bad = app.submit("divide", 0)
    good = app.submit("divide", 2)
    assert app.run_all() == [bad, good]
    assert bad.status == "FAILED"
    assert "ZeroDivisionError" in bad.error
    assert good.result == 5
    assert good.error is None
