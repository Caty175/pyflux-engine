import json
import logging
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from threading import Event, Lock, Thread

from psycopg import Error as DatabaseError
from redis.exceptions import RedisError

from ..broker.redis import Delivery, RedisBroker
from ..core.executor import execute
from ..core.task import Task
from ..scheduler.engine import PyFlux
from ..storage.store import Store

logger = logging.getLogger(__name__)


def process(app: PyFlux, message_id: str, raw: str) -> Task:
    task = Task("invalid")
    task.id = message_id
    try:
        payload = json.loads(raw)
        if not isinstance(payload["id"], str):
            raise TypeError("Invalid task ID")
        task.id = payload["id"]
        task.name = payload["name"]
        task.args = tuple(payload["args"])
        task.kwargs = payload["kwargs"]
        task.priority = payload["priority"]
        function = app.resolve(task.name)
    except (KeyError, TypeError, ValueError) as exc:
        task.status = "FAILED"
        task.error = f"Invalid task: {exc}"
    else:
        execute(task, function)
    return task


def serve(
    app: PyFlux,
    broker: RedisBroker,
    name: str,
    store: Store | None = None,
    *,
    capacity: int = 1,
    shutdown: Event | None = None,
) -> None:
    if type(capacity) is not int or capacity < 1:
        raise ValueError("capacity must be a positive integer")
    if store:
        store.setup()
        store.heartbeat(name)
    broker.setup()
    broker.heartbeat(name)
    shutdown = shutdown or Event()
    stop_pulse = Event()
    active: set[Delivery] = set()
    lock = Lock()

    def pulse() -> None:
        while not stop_pulse.wait(min(5, broker.lease_ms / 3000)):
            with lock:
                current = tuple(active)
            try:
                broker.renew_all(current)
                broker.heartbeat(name)
                if store:
                    store.heartbeat(name)
            except (RedisError, DatabaseError):
                logger.exception("Worker heartbeat failed")

    def handle(delivery: Delivery) -> None:
        with lock:
            active.add(delivery)
        try:
            task = (
                store.handle(app, broker, delivery)
                if store
                else process(app, delivery.message_id, delivery.raw)
            )
            if not broker.finish(delivery, task):
                logger.warning("Lost lease for %s", task.id)
        except (RedisError, DatabaseError):
            # Leave the unacknowledged entry available for lease recovery.
            logger.exception("Worker storage operation failed")
        finally:
            with lock:
                active.remove(delivery)

    thread = Thread(target=pulse, daemon=True)
    thread.start()
    print(f"{name} ready on {broker.stream}", flush=True)
    try:
        with ThreadPoolExecutor(max_workers=capacity) as pool:
            running: set[Future[None]] = set()
            while not shutdown.is_set():
                # Only the dispatcher reads the stream and advances the reclaim cursor.
                if len(running) == capacity:
                    done, running = wait(running, return_when=FIRST_COMPLETED)
                    for future in done:
                        future.result()
                if shutdown.is_set():
                    break
                try:
                    delivery = broker.receive(name)
                except RedisError:
                    logger.exception("Worker receive failed")
                    shutdown.wait(1)
                    continue
                if delivery:
                    if capacity == 1:
                        handle(delivery)
                    else:
                        running.add(pool.submit(handle, delivery))
            for future in running:
                future.result()
    finally:
        stop_pulse.set()
        thread.join()
