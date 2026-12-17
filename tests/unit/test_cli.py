from typer.testing import CliRunner

from pyflux import cli

runner = CliRunner()


def test_worker_cli(monkeypatch):
    calls = []
    monkeypatch.setattr(
        cli, "serve", lambda *args, **kwargs: calls.append((args, kwargs))
    )
    command = ["worker", "start", "--name", "test"]
    assert runner.invoke(cli.cli, command + ["--capacity", "0"]).exit_code == 2
    assert runner.invoke(cli.cli, command + ["--app", "bad"]).exit_code == 2
    result = runner.invoke(
        cli.cli, command + ["--capacity", "2", "--durable", "--queue", "sample"]
    )
    assert result.exit_code == 0, result.output
    ((args, kwargs),) = calls
    assert args[1].prefix == "pyflux:sample"
    assert args[2] == "test"
    assert isinstance(args[3], cli.Store)
    assert kwargs == {"capacity": 2}


def test_migrate_cli(monkeypatch):
    calls = []
    monkeypatch.setattr(cli.Store, "setup", lambda self: calls.append(self))
    assert runner.invoke(cli.cli, ["migrate"]).exit_code == 0
    assert len(calls) == 1
