import json
import os
from dataclasses import dataclass
from random import SystemRandom
from typing import Any
from uuid import uuid4

from redis import Redis
from redis.exceptions import ResponseError

from ..core.task import Task
from . import transitions as lua


@dataclass(frozen=True)
class Delivery:
    message_id: str
    raw: str
    owner: str
    token: str


def retry_delay(attempt: int) -> float:
    """Equal jitter in the upper half of the capped exponential window."""
    ceiling = min(60, 2 ** min(attempt, 6))
    return SystemRandom().uniform(ceiling / 2, ceiling)


class RedisBroker:
    group = "workers"

    def __init__(
        self, url: str | None = None, queue: str | None = None, *, lease_ms: int = 15000
    ):
        self.client: Any = Redis.from_url(
            url or os.getenv("PYFLUX_REDIS_URL", "redis://127.0.0.1:16379/0"),
            decode_responses=True,
            socket_timeout=5,
            socket_connect_timeout=3,
        )
        self.prefix = "pyflux:" + (queue or os.getenv("PYFLUX_QUEUE", "default"))
        self.stream = self.prefix + ":tasks"

        if lease_ms < 300:
            raise ValueError("Lease must be at least 300 ms")
        self.lease_ms = lease_ms
        self.cursor = "0-0"
        self.retries = self.prefix + ":retries"
        self.dead = self.prefix + ":dead"

    def setup(self) -> None:
        try:
            self.client.xgroup_create(self.stream, self.group, id="0", mkstream=True)
        except ResponseError as exc:
            if not str(exc).startswith("BUSYGROUP"):
                raise

    def publish(self, task: Task) -> None:
        data = json.dumps(
            {
                "id": task.id,
                "name": task.name,
                "args": task.args,
                "kwargs": task.kwargs,
                "priority": task.priority,
                "max_retries": task.max_retries,
                "attempt": 1,
            },
            allow_nan=False,
        )
        self.client.eval(
            lua.PUBLISH,
            3,
            self.stream,
            f"{self.prefix}:active:{task.id}",
            f"{self.prefix}:result:{task.id}",
            data,
        )

    def _lease_args(self, delivery: Delivery) -> tuple[Any, ...]:
        return (
            2,
            self.stream,
            f"{self.prefix}:lease:{delivery.message_id}",
            self.group,
            delivery.message_id,
            delivery.owner,
            delivery.token,
            self.lease_ms,
        )

    def _lease(self, script: str, delivery: Delivery) -> bool:
        return bool(self.client.eval(script, *self._lease_args(delivery)))

    def renew(self, delivery: Delivery) -> bool:
        return self._lease(lua.RENEW, delivery)

    def renew_all(self, deliveries: tuple[Delivery, ...]) -> None:
        """Refresh every occupied slot in one Redis round trip."""
        if not deliveries:
            return
        with self.client.pipeline(transaction=False) as pipe:
            for delivery in deliveries:
                pipe.eval(lua.RENEW, *self._lease_args(delivery))
            pipe.execute()

    def receive(self, name: str) -> Delivery | None:
        self.client.eval(lua.PROMOTE, 2, self.retries, self.stream)
        claimed = self.client.xautoclaim(
            self.stream, self.group, name, self.lease_ms, start_id=self.cursor, count=1
        )
        self.cursor = claimed[0]
        if claimed[1]:
            message_id, fields = claimed[1][0]
        else:
            batch = self.client.xreadgroup(
                self.group, name, {self.stream: ">"}, count=1, block=500
            )
            if not batch:
                return None
            message_id, fields = batch[0][1][0]
        delivery = Delivery(message_id, fields.get("data", ""), name, uuid4().hex)
        return delivery if self._lease(lua.ACQUIRE, delivery) else None

    def pending(self) -> int:
        return int(self.client.xpending(self.stream, self.group)["pending"])

    def heartbeat(self, name: str) -> None:
        self.client.set(f"{self.prefix}:worker:{name}", os.getpid(), ex=15)

    def result(self, task_id: str) -> dict[str, Any] | None:
        raw = self.client.get(f"{self.prefix}:result:{task_id}")
        return json.loads(raw) if raw else None

    def finish(self, delivery: Delivery, task: Task) -> bool:
        try:
            payload = json.loads(delivery.raw)
            attempt = payload.get("attempt", 1)
            limit = payload.get("max_retries", 0)
            if type(attempt) is not int or type(limit) is not int or attempt < 1:
                attempt, limit = 1, 0
        except (ValueError, AttributeError):
            attempt, limit = 1, 0
        record = {
            "status": task.status,
            "result": task.result,
            "error": task.error,
            "worker": delivery.owner,
            "attempt": attempt,
            "pid": os.getpid(),
        }
        try:
            data = json.dumps(record, allow_nan=False)
        except (TypeError, ValueError, RecursionError) as exc:
            record.update(
                status="FAILED", result=None, error=f"Invalid JSON result: {exc}"
            )
            data = json.dumps(record)
        action = record["status"]
        delay = 0
        raw = delivery.raw
        if action == "FAILED" and attempt <= limit:
            action = "retry"
            payload["attempt"] = attempt + 1
            raw = json.dumps(payload)
            delay = round(retry_delay(attempt) * 1000)
        return bool(
            self.client.eval(
                lua.FINISH,
                6,
                self.stream,
                f"{self.prefix}:lease:{delivery.message_id}",
                f"{self.prefix}:active:{task.id}",
                f"{self.prefix}:result:{task.id}",
                self.retries,
                self.dead,
                delivery.token,
                self.group,
                delivery.message_id,
                action,
                delay,
                raw,
                data,
            )
        )
