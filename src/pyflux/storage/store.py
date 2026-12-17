import json
import os
from typing import Any
from uuid import UUID, uuid4

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from sqlalchemy import text

from ..broker.redis import Delivery, RedisBroker, retry_delay
from ..core.executor import execute
from ..core.task import Task
from ..scheduler.engine import PyFlux
from .migrate import database_engine, upgrade


class Conflict(Exception):
    pass


class Missing(Exception):
    pass


def enqueue(db: Any, task_id: UUID, attempt: int = 1, delay: float = 0) -> None:
    db.execute(
        """INSERT INTO outbox_events(id,task_id,attempt,due)
        VALUES (%s,%s,%s,now()+%s * interval '1 second')""",
        (uuid4(), task_id, attempt, delay),
    )


def advance(db: Any, workflow: UUID | None) -> None:
    if workflow is None:
        return
    # Serialize sibling completions so the last parent always sees prior commits.
    db.execute("SELECT id FROM workflows WHERE id=%s FOR UPDATE", (workflow,))
    while True:
        changed = db.execute(
            """UPDATE tasks t SET status='SKIPPED'
            WHERE workflow_id=%s AND status='WAITING' AND EXISTS (
            SELECT FROM task_dependencies d JOIN tasks p ON p.id=d.parent_id
            WHERE d.task_id=t.id AND p.status IN ('FAILED','SKIPPED','CANCELLED'))""",
            (workflow,),
        )
        if not changed.rowcount:
            break
    ready = db.execute(
        """UPDATE tasks t SET status='PENDING'
        WHERE workflow_id=%s AND status='WAITING' AND NOT EXISTS (
        SELECT FROM task_dependencies d JOIN tasks p ON p.id=d.parent_id
        WHERE d.task_id=t.id AND p.status!='SUCCESS') RETURNING id""",
        (workflow,),
    ).fetchall()
    for row in ready:
        enqueue(db, row["id"])


class Store:
    def __init__(self, dsn: str | None = None):
        self.dsn = dsn or os.getenv(
            "PYFLUX_DATABASE_URL",
            "postgresql://pyflux:pyflux_dev@127.0.0.1:15432/pyflux",
        )

        self.engine = database_engine(self.dsn)

    def connect(self) -> Any:
        return psycopg.connect(self.dsn, row_factory=dict_row, connect_timeout=3)

    def setup(self) -> None:
        upgrade(self.engine)

    def metrics(self) -> dict[str, Any]:
        # Read both gauges from the same PostgreSQL snapshot.
        query = text("""
            SELECT COALESCE(jsonb_object_agg(status, n), '{}'::jsonb) AS tasks,
                (SELECT count(*) FROM outbox_events
                 WHERE NOT closed AND published_at IS NULL) AS outbox_pending
            FROM (SELECT status, count(*) AS n FROM tasks GROUP BY status) AS counts
        """)
        with self.engine.connect() as db:
            return dict(db.execute(query).mappings().one())

    def workers(self) -> list[dict[str, Any]]:
        query = text("""
            SELECT *, heartbeat > now()-interval '15 seconds' AS online
            FROM workers ORDER BY name
        """)
        with self.engine.connect() as db:
            return [dict(row) for row in db.execute(query).mappings()]

    def submit(
        self, steps: dict[str, Any], workflow: UUID | None = None
    ) -> dict[str, UUID]:
        ids = {key: uuid4() for key in steps}
        with self.connect() as db:
            if workflow:
                db.execute("INSERT INTO workflows(id) VALUES (%s)", (workflow,))
            for key, spec in steps.items():
                status = "WAITING" if spec.requires else "PENDING"
                db.execute(
                    """INSERT INTO tasks(id,name,args,kwargs,priority,max_retries,status,workflow_id,step)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (
                        ids[key],
                        spec.name,
                        Jsonb(spec.args),
                        Jsonb(spec.kwargs),
                        spec.priority,
                        spec.max_retries,
                        status,
                        workflow,
                        key if workflow else None,
                    ),
                )
                if not spec.requires:
                    enqueue(db, ids[key], delay=spec.delay)
            for key, spec in steps.items():
                for parent in set(spec.requires):
                    db.execute(
                        "INSERT INTO task_dependencies VALUES (%s,%s)",
                        (ids[key], ids[parent]),
                    )
        return ids

    def change(self, task_id: UUID, retry: bool) -> None:
        with self.connect() as db:
            row = db.execute(
                "SELECT * FROM tasks WHERE id=%s FOR UPDATE", (task_id,)
            ).fetchone()
            if not row:
                raise Missing
            if retry:
                if row["status"] not in ("FAILED", "CANCELLED"):
                    raise Conflict
                blocked = db.execute(
                    """SELECT 1 FROM task_dependencies d
                    JOIN tasks p ON p.id=d.parent_id WHERE d.task_id=%s AND p.status!='SUCCESS'
                    LIMIT 1""",
                    (task_id,),
                ).fetchone()
                if blocked:
                    raise Conflict
                db.execute("DELETE FROM task_results WHERE task_id=%s", (task_id,))
                enqueue(db, task_id)
                status = "PENDING"
            else:
                if row["status"] not in ("PENDING", "PUBLISHED", "WAITING"):
                    raise Conflict
                db.execute(
                    "UPDATE outbox_events SET closed=true WHERE task_id=%s AND NOT closed",
                    (task_id,),
                )
                status = "CANCELLED"
            db.execute("UPDATE tasks SET status=%s WHERE id=%s", (status, task_id))
            advance(db, row["workflow_id"])

    def publish_one(self, broker: RedisBroker) -> bool:
        with self.connect() as db:
            row = db.execute("""SELECT e.id,t.id AS task_id,t.priority FROM outbox_events e
                JOIN tasks t ON t.id=e.task_id WHERE NOT e.closed AND e.published_at IS NULL
                AND e.due<=now() AND t.status='PENDING'
                ORDER BY t.priority DESC,e.due,e.id LIMIT 1 FOR UPDATE OF t SKIP LOCKED""").fetchone()
            if not row:
                return False
            # Only send an event reference. Workers resolve trusted payloads from PostgreSQL.
            message = Task("outbox", priority=row["priority"])
            message.id = str(row["id"])
            broker.publish(message)
            db.execute(
                "UPDATE outbox_events SET published_at=now() WHERE id=%s", (row["id"],)
            )
            db.execute(
                "UPDATE tasks SET status='PUBLISHED' WHERE id=%s", (row["task_id"],)
            )
            return True

    def heartbeat(self, name: str) -> None:
        with self.connect() as db:
            db.execute(
                """INSERT INTO workers VALUES (%s,%s,now()) ON CONFLICT(name)
                DO UPDATE SET pid=excluded.pid,heartbeat=now()""",
                (name, os.getpid()),
            )

    def handle(self, app: PyFlux, broker: RedisBroker, delivery: Delivery) -> Task:
        event = UUID(json.loads(delivery.raw)["id"])
        receipt = Task("outbox")
        receipt.id = str(event)
        receipt.status = "SUCCESS"
        with self.connect() as db:
            row = db.execute(
                """SELECT t.*,e.attempt FROM tasks t JOIN outbox_events e ON t.id=e.task_id
                WHERE e.id=%s AND NOT e.closed FOR UPDATE OF t,e""",
                (event,),
            ).fetchone()
            if not row:
                return receipt
            if not broker.renew(delivery):
                return receipt
            tid = row["id"]
            db.execute("UPDATE tasks SET status='RUNNING' WHERE id=%s", (tid,))
            db.execute(
                """UPDATE task_attempts SET status='INTERRUPTED',finished_at=now()
                WHERE task_id=%s AND status='RUNNING'""",
                (tid,),
            )
            db.execute(
                """INSERT INTO task_attempts(token,task_id,worker,attempt,status)
                VALUES(%s,%s,%s,%s,'RUNNING')""",
                (delivery.token, tid, delivery.owner, row["attempt"]),
            )
        task = Task(row["name"], tuple(row["args"]), row["kwargs"])
        task.id = str(tid)
        try:
            function = app.resolve(task.name)
        except KeyError:
            task.status = "FAILED"
            task.error = "Unregistered worker function"
        else:
            execute(task, function)
        try:
            encoded = json.dumps(task.result, allow_nan=False, ensure_ascii=False)
            encoded.encode("utf-8")
            if "\u0000" in encoded:
                raise ValueError("PostgreSQL JSON cannot contain NUL")
        except (ValueError, TypeError, RecursionError):
            task.status = "FAILED"
            task.error = "Invalid JSON result"
            task.result = None
        if task.error:
            task.error = (
                task.error.replace("\x00", "").encode("utf-8", "replace").decode()
            )
        with self.connect() as db:
            db.execute("SELECT id FROM tasks WHERE id=%s FOR UPDATE", (tid,))
            if not broker.renew(delivery):
                return receipt
            db.execute(
                """UPDATE task_attempts SET status=%s,finished_at=now(),error=%s
                WHERE token=%s""",
                (task.status, task.error, delivery.token),
            )
            db.execute("UPDATE outbox_events SET closed=true WHERE id=%s", (event,))
            status = task.status
            if status == "FAILED" and row["attempt"] <= row["max_retries"]:
                enqueue(db, tid, row["attempt"] + 1, retry_delay(row["attempt"]))
                db.execute("UPDATE tasks SET status='PENDING' WHERE id=%s", (tid,))
            else:
                db.execute(
                    "INSERT INTO task_results(task_id,result,error) VALUES(%s,%s,%s)",
                    (tid, Jsonb(task.result), task.error),
                )
                db.execute("UPDATE tasks SET status=%s WHERE id=%s", (status, tid))
                advance(db, row["workflow_id"])
        return receipt
