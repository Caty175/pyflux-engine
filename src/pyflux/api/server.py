import logging
import os
from contextlib import asynccontextmanager
from threading import Event, Thread
from typing import Any
from uuid import UUID, uuid4

import psycopg
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse, Response
from prometheus_client import CollectorRegistry, Gauge, generate_latest
from prometheus_client.exposition import CONTENT_TYPE_LATEST
from pydantic import BaseModel, ConfigDict, Field
from redis.exceptions import RedisError

from .. import PyFlux, topological_sort
from ..broker.redis import RedisBroker
from ..storage.store import Conflict, Missing, Store

logger = logging.getLogger(__name__)


class Submission(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    name: str
    args: list[Any] = Field(default_factory=list)
    kwargs: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(default=5, ge=-2147483648, le=2147483647)
    max_retries: int = Field(default=0, ge=0, le=100)
    delay: float = Field(default=0, ge=0, le=31536000)
    requires: list[str] = Field(default_factory=list)


class Workflow(BaseModel):
    model_config = ConfigDict(extra="forbid")
    steps: dict[str, Submission] = Field(min_length=1, max_length=1000)


def create_api(
    registry: PyFlux, store: Store | None = None, broker: RedisBroker | None = None
) -> FastAPI:
    database = store or Store()
    queue = broker or RedisBroker(queue=os.getenv("PYFLUX_API_QUEUE", "api"))

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        database.setup()
        stop = Event()

        def dispatch() -> None:
            while not stop.is_set():
                try:
                    if not database.publish_one(queue):
                        stop.wait(0.25)
                except (RedisError, psycopg.Error):
                    logger.exception("Outbox publication failed")
                    stop.wait(2)

        thread = Thread(target=dispatch, daemon=True)
        thread.start()
        try:
            yield
        finally:
            stop.set()
            thread.join(timeout=6)

    api = FastAPI(title="PyFlux", lifespan=lifespan)

    def validate(spec: Submission) -> None:
        try:
            registry.resolve(spec.name)
        except KeyError as exc:
            raise HTTPException(422, "Unregistered function") from exc

    def lookup(task_id: UUID) -> dict[str, Any]:
        with database.connect() as db:
            row = db.execute("SELECT * FROM tasks WHERE id=%s", (task_id,)).fetchone()
            if not row:
                raise HTTPException(404, "Unknown task")
            row["attempts"] = db.execute(
                """SELECT worker,attempt,status,error,started_at,finished_at
                FROM task_attempts WHERE task_id=%s ORDER BY started_at""",
                (task_id,),
            ).fetchall()
            return dict(row)

    @api.post("/tasks", status_code=202)
    def submit(spec: Submission):
        validate(spec)
        if spec.requires:
            raise HTTPException(422, "Dependencies require a workflow")
        return {"id": database.submit({"task": spec})["task"]}

    @api.get("/tasks")
    def tasks(limit: int = Query(100, ge=1, le=500), offset: int = Query(0, ge=0)):
        with database.connect() as db:
            return db.execute(
                "SELECT * FROM tasks ORDER BY created_at DESC,id LIMIT %s OFFSET %s",
                (limit, offset),
            ).fetchall()

    @api.get("/tasks/{task_id}")
    def task(task_id: UUID):
        return lookup(task_id)

    @api.get("/tasks/{task_id}/result")
    def result(task_id: UUID):
        with database.connect() as db:
            row = db.execute(
                """SELECT t.status,r.result,r.error,r.finished_at FROM tasks t
                LEFT JOIN task_results r ON r.task_id=t.id WHERE t.id=%s""",
                (task_id,),
            ).fetchone()
            if not row:
                raise HTTPException(404, "Unknown task")
            if row["status"] in ("WAITING", "PENDING", "PUBLISHED", "RUNNING"):
                return JSONResponse({"status": row["status"]}, status_code=202)
            return row

    def change(task_id: UUID, retry: bool):
        try:
            database.change(task_id, retry)
        except Missing as exc:
            raise HTTPException(404, "Unknown task") from exc
        except Conflict as exc:
            raise HTTPException(409, "Invalid task state") from exc
        return lookup(task_id)

    @api.post("/tasks/{task_id}/cancel")
    def cancel(task_id: UUID):
        return change(task_id, False)

    @api.post("/tasks/{task_id}/retry", status_code=202)
    def retry(task_id: UUID):
        return change(task_id, True)

    @api.get("/workers")
    def workers():
        with database.connect() as db:
            return db.execute(
                "SELECT *, heartbeat > now()-interval '15 seconds' AS online FROM workers ORDER BY name"
            ).fetchall()

    @api.post("/workflows", status_code=202)
    def workflow(body: Workflow):
        for spec in body.steps.values():
            validate(spec)
            if spec.requires and spec.delay:
                raise HTTPException(422, "Delay is supported on roots only")
        try:
            topological_sort({k: s.requires for k, s in body.steps.items()})
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        workflow_id = uuid4()
        return {"id": workflow_id, "tasks": database.submit(body.steps, workflow_id)}

    @api.get("/health")
    def health():
        try:
            with database.connect() as db:
                db.execute("SELECT 1")
            queue.client.ping()
        except (psycopg.Error, RedisError) as exc:
            raise HTTPException(503, "Backend unavailable") from exc
        return {"status": "ok"}

    @api.get("/metrics/json")
    def metrics():
        with database.connect() as db:
            counts = db.execute(
                "SELECT status,count(*) AS n FROM tasks GROUP BY status"
            ).fetchall()
            backlog = db.execute(
                "SELECT count(*) AS n FROM outbox_events WHERE NOT closed AND published_at IS NULL"
            ).fetchone()
            return {
                "tasks": {r["status"]: r["n"] for r in counts},
                "outbox_pending": backlog["n"],
            }

    @api.get("/metrics", response_class=Response)
    def scrape() -> Response:
        snapshot = metrics()
        registry = CollectorRegistry()
        tasks = Gauge(
            "pyflux_tasks",
            "Current durable tasks by state.",
            ["status"],
            registry=registry,
        )
        for status in (
            "WAITING",
            "PENDING",
            "PUBLISHED",
            "RUNNING",
            "SUCCESS",
            "FAILED",
            "CANCELLED",
            "SKIPPED",
        ):
            tasks.labels(status).set(snapshot["tasks"].get(status, 0))
        Gauge(
            "pyflux_outbox_pending",
            "Open events awaiting publication.",
            registry=registry,
        ).set(snapshot["outbox_pending"])
        return Response(
            generate_latest(registry), headers={"Content-Type": CONTENT_TYPE_LATEST}
        )

    return api
