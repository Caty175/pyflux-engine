import csv
import os
import subprocess
import sys
from contextlib import contextmanager
from multiprocessing import get_context
from pathlib import Path
from threading import Event, Thread, Timer
from time import sleep
from uuid import uuid4

import httpx
import psycopg
import pytest
import uvicorn
from prometheus_client.parser import text_string_to_metric_families
from psycopg import sql
from redis.exceptions import RedisError

from examples.distributed import app
from pyflux import PyFlux
from pyflux.api.server import Submission, create_api
from pyflux.broker.redis import RedisBroker
from pyflux.sdk import Client
from pyflux.storage.store import Store
from pyflux.workers.redis_worker import serve

pytestmark = pytest.mark.skipif(
    not os.getenv("PYFLUX_TEST_DATABASE"), reason="requires PostgreSQL and Redis"
)


def worker(queue):
    serve(app, RedisBroker(queue=queue), "test-worker", Store(), capacity=2)


@contextmanager
def running(store, broker):
    config = uvicorn.Config(
        create_api(app, store, broker), host="127.0.0.1", port=0, log_level="error"
    )
    sock = config.bind_socket()
    server = uvicorn.Server(config)
    thread = Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
    thread.start()
    try:
        for _ in range(100):
            if server.started:
                break
            sleep(0.05)
        assert server.started
        with Client(f"http://127.0.0.1:{sock.getsockname()[1]}") as client:
            yield client
    finally:
        server.should_exit = True
        thread.join(10)
        sock.close()


@pytest.fixture
def isolated(monkeypatch):
    schema = "verify_" + uuid4().hex
    store = Store()
    broker = RedisBroker(queue=schema)
    with store.connect() as db:
        db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    monkeypatch.setenv("PGOPTIONS", f"-c search_path={schema}")
    try:
        store.setup()
        yield store, broker, schema
    finally:
        with store.connect() as db:
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
        keys = list(broker.client.scan_iter(match=broker.prefix + ":*"))
        if keys:
            broker.client.delete(*keys)


def test_ambiguous_publish(isolated, monkeypatch):
    store, broker, _ = isolated
    store.submit({"a": Submission(name="square", args=[3])})
    publish = broker.publish

    def ambiguous(task):
        publish(task)
        raise RedisError("lost reply")

    with monkeypatch.context() as patch:
        patch.setattr(broker, "publish", ambiguous)
        with pytest.raises(RedisError):
            store.publish_one(broker)
    assert store.publish_one(broker)
    assert not store.publish_one(broker)
    assert broker.client.xlen(broker.stream) == 1


def test_external_client(isolated):
    store, broker, queue = isolated
    proc = get_context("spawn").Process(target=worker, args=(queue,))
    proc.start()
    try:
        with running(store, broker) as client:
            assert client.health()["status"] == "ok"
            assert client.http.post("/tasks", json={"name": "eval"}).status_code == 422
            assert client.http.get(f"/tasks/{uuid4()}").status_code == 404
            task = client.submit("square", 12)
            assert client.wait(task, 10)["result"] == 144
            assert client.task(task)["attempts"][0]["worker"] == "test-worker"
            assert client.workers()[0]["online"]
            with pytest.raises(httpx.HTTPStatusError) as exc:
                client.cancel(task)
            assert exc.value.response.status_code == 409
            delayed = client.submit("square", 4, delay=60)
            assert client.result(delayed)["status"] == "PENDING"
            assert client.cancel(delayed)["status"] == "CANCELLED"
            client.retry(delayed)
            assert client.wait(delayed, 10)["result"] == 16
            root = {"name": "square", "args": [3]}
            child = {**root, "requires": ["a"]}
            with pytest.raises(httpx.HTTPStatusError):
                client.workflow({"a": child})
            steps = client.workflow({"a": root, "b": child})["tasks"]
            assert client.wait(steps["b"], 10)["result"] == 9
            failed = client.workflow(
                {"a": {"name": "square", "args": [None], "max_retries": 1}, "b": child}
            )["tasks"]
            assert client.wait(failed["b"], 10)["status"] == "SKIPPED"
            assert len(client.task(failed["a"])["attempts"]) == 2
            assert len(client.tasks()) == 6
            assert client.metrics()["outbox_pending"] == 0
            for _ in range(2):
                response = client.http.get("/metrics")
                assert response.headers["content-type"].startswith("text/plain")
                samples = {
                    (sample.name, sample.labels.get("status")): sample.value
                    for family in text_string_to_metric_families(response.text)
                    for sample in family.samples
                }
                assert samples["pyflux_tasks", "SUCCESS"] == 4
                assert samples["pyflux_tasks", "FAILED"] == 1
                assert samples["pyflux_tasks", "WAITING"] == 0
                assert samples["pyflux_outbox_pending", None] == 0
        with running(Store(), broker) as client:
            assert client.result(task)["result"] == 144
    finally:
        proc.terminate()
        proc.join(5)


def test_durable_redelivery_and_cancel(isolated):
    store, broker, _ = isolated
    broker.setup()
    ids = store.submit({"task": Submission(name="square", args=[5])})
    assert store.publish_one(broker)
    delivery = broker.receive("test")
    receipt = store.handle(app, broker, delivery)
    # Simulate redelivery after database commit but before acknowledgement.
    store.handle(app, broker, delivery)
    assert broker.finish(delivery, receipt)
    with store.connect() as db:
        assert (
            db.execute("SELECT count(*) AS n FROM task_attempts").fetchone()["n"] == 1
        )
        assert (
            db.execute(
                "SELECT result FROM task_results WHERE task_id=%s", (ids["task"],)
            ).fetchone()["result"]
            == 25
        )
    cancelled = store.submit({"task": Submission(name="square", args=[6])})
    assert store.publish_one(broker)
    store.change(cancelled["task"], False)
    delivery = broker.receive("test")
    assert broker.finish(delivery, store.handle(app, broker, delivery))
    with store.connect() as db:
        assert (
            db.execute("SELECT count(*) AS n FROM task_attempts").fetchone()["n"] == 1
        )


def test_upgrade_existing_database(isolated):
    store, _, _ = isolated
    store.submit({"a": Submission(name="square", args=[3])})
    with store.connect() as db:
        # Simulate the original unversioned schema in this isolated fixture.
        db.execute("DROP TABLE alembic_version")
    store.setup()
    store.setup()
    with store.connect() as db:
        assert db.execute("SELECT version_num FROM alembic_version").fetchall() == [
            {"version_num": "0001"}
        ]
        assert db.execute("SELECT name FROM tasks").fetchall() == [{"name": "square"}]
        assert (
            db.execute("SELECT count(*) AS n FROM outbox_events").fetchone()["n"] == 1
        )


def test_durable_worker_refills_free_slot_during_heartbeat_error(
    isolated, monkeypatch, caplog
):
    store, broker, _ = isolated
    broker.lease_ms = 1500
    registry = PyFlux()
    recovered = Event()
    refilled = Event()
    shutdown = Event()
    heartbeat = store.heartbeat
    calls = 0

    def flaky_heartbeat(name):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise psycopg.OperationalError("temporary heartbeat outage")
        heartbeat(name)
        if calls >= 3:
            recovered.set()

    monkeypatch.setattr(store, "heartbeat", flaky_heartbeat)

    @registry.task
    def controlled(index):
        if index == 0:
            assert refilled.wait(6)
            assert recovered.wait(6)
        elif index == 2:
            refilled.set()
        return index

    broker.setup()
    for index in range(3):
        store.submit({"a": Submission(name="controlled", args=[index])})
        assert store.publish_one(broker)

    finish = broker.finish

    def stop_after_drain(delivery, task):
        accepted = finish(delivery, task)
        if not broker.client.xlen(broker.stream):
            shutdown.set()
        return accepted

    monkeypatch.setattr(broker, "finish", stop_after_drain)
    timeout = Timer(15, shutdown.set)
    timeout.start()
    try:
        serve(registry, broker, "durable", store, capacity=2, shutdown=shutdown)
    finally:
        timeout.cancel()
    assert "Worker heartbeat failed" in caplog.text
    assert recovered.is_set()
    assert broker.pending() == broker.client.xlen(broker.stream) == 0
    with store.connect() as db:
        rows = db.execute("SELECT result FROM task_results ORDER BY result").fetchall()
        assert [r["result"] for r in rows] == [0, 1, 2]


@pytest.mark.skipif(
    not os.getenv("PYFLUX_TEST_LOCUST"), reason="opt-in Locust load run"
)
def test_locust(isolated, tmp_path):
    store, broker, queue = isolated
    proc = get_context("spawn").Process(target=worker, args=(queue,))
    proc.start()
    try:
        with running(store, broker) as client:
            prefix = tmp_path / "locust"
            subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "locust",
                    "-f",
                    str(
                        Path(__file__).resolve().parents[2] / "benchmarks/locustfile.py"
                    ),
                    "--host",
                    str(client.http.base_url).rstrip("/"),
                    "--headless",
                    "-u",
                    "4",
                    "-r",
                    "4",
                    "-t",
                    "10s",
                    "--stop-timeout",
                    "20",
                    "--only-summary",
                    "--csv",
                    str(prefix),
                ],
                check=True,
                timeout=70,
            )
            with (tmp_path / "locust_stats.csv").open(encoding="utf-8-sig") as stats:
                rows = {row["Name"]: row for row in csv.DictReader(stats)}
            assert int(rows["Aggregated"]["Failure Count"]) == 0
            assert int(rows["/tasks/{id}/result"]["Request Count"]) > 0
            with store.connect() as db:
                counts = db.execute(
                    "SELECT status, count(*) AS n FROM tasks GROUP BY status"
                ).fetchall()
                print("Locust outcomes", counts)
                assert {row["status"] for row in counts} == {"SUCCESS", "CANCELLED"}
    finally:
        proc.terminate()
        proc.join(5)
