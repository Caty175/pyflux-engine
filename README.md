# PyFlux Engine

Python 3.12+ task processing with local execution, Redis workers and optional
PostgreSQL persistence. The [release notes](CHANGELOG.md) describe 0.1.0.
See [release verification](docs/release.md) and [profiling results](docs/performance.md).

## Quick start

Install the local wheel or run `uv sync --locked` from the checkout.
The in-memory runner needs no Redis or PostgreSQL service.

```python
from pyflux import PyFlux

app = PyFlux()


@app.task
def square(n: int) -> int:
    return n * n


job = app.submit("square", 12)
app.run_all()
assert job.result == 144
```

The tables below preserve the original benchmark runs. The independent
[release measurements](reports/release/) use the same workloads. Run
`python -m benchmarks.run_all` from an activated checkout with Redis running
to regenerate and verify the release reports without replacing the baseline.

PyFlux schedules Python functions in memory and runs them sequentially or
concurrently. Run these commands from the project root with uv installed.

```powershell
uv sync
uv run python examples/invoices.py
uv run python examples/concurrent_tasks.py
uv run python benchmarks/execution.py
uv run python examples/scheduler.py
uv run pytest --cov=pyflux
uv run ruff check .
uv run mypy src
uv run python benchmarks/scheduling.py
```

On this Windows checkout you can also use .\.venv\Scripts\python.exe directly.

## Submit a decorated task

Start Redis with `docker compose up -d redis`. Save the following as
`invoice.py`, or use the included [invoice example](examples/invoice.py).

```python
from pyflux import PyFlux

app = PyFlux(broker_url="redis://127.0.0.1:16379/0", queue="invoices")


@app.task(priority=5, max_retries=3)
def generate_invoice(order_id):
    return {"invoice": order_id}


if __name__ == "__main__":
    task = generate_invoice.delay(12345)
    print(task.id)
    print(task.status())
    print(task.result(timeout=30))
```

To run the included example, start the worker in one terminal and the
producer in another from the project root.

```powershell
uv run pyflux worker start --name invoice --app examples.invoice:app
uv run python -m examples.invoice
```

A direct call runs the function normally. Both `@app.task` and `@app.task(...)`
expose `.delay()`, which forwards all arguments to the function. With a broker
URL, it dispatches the app's ready queue in priority order. Already published
messages retain stream order. A rate limiter may leave tasks pending until
the next `app.publish_ready(app.broker)` call. Redis handles report PUBLISHED
until a terminal result arrives, including during retries. Results expire
from Redis after 24 hours. A failed task raises RuntimeError on result lookup.
The default wait is 30 seconds. TimeoutError leaves the task running.

With `PyFlux()`, call `app.run_all()` or await `app.run_concurrent()` before
reading local results. Automatic retries apply to distributed execution.
The existing `app.submit()` returns a Task with status and result attributes.
It inherits decorator defaults and accepts explicit scheduling overrides.

## Scheduling

```python
from pyflux import PyFlux

app = PyFlux(scheduler="heap", capacity=100, aging_interval=60)


@app.task
def invoice(order):
    return f"Invoice for {order}"


later = app.submit("invoice", 42, delay=30)
urgent = app.submit("invoice", 43, priority=10)
assert app.run_next() is urgent
print(urgent.result)
app.cancel(later.id)
```

The highest integer priority runs first, with submission order breaking ties.
The default priority is 5. The submit keywords priority and delay are reserved
for scheduling. Use a wrapper if a function takes those keyword arguments.
The decorator preserves direct function calls. Arguments are held by reference.

- Delay is measured in seconds on a monotonic clock. A separate min-heap holds
  future tasks. run_next() returns None when none are ready. run_all() drains
  ready tasks. Call again after a delay expires. Neither method waits.
- Aging is off by default. Set aging_interval to the seconds per extra priority
  point. Scores increase continuously from eligibility. Subtracting the common
  current time term keeps heap keys stable while older tasks gain on new arrivals.
- Capacity defaults to unlimited. Ready and delayed tasks both count. A full
  queue raises queue.Full. cancel(id) removes a pending task in O(n), sets
  CANCELLED and frees its slot. It returns False for unknown or finished IDs.
- Inspect task.status, task.result and task.error after execution. Exceptions
  mark a task FAILED and the next task can run. There are no background workers
  or persistent storage.

## Benchmark 1 - Priority scheduling

Median total insertion time in milliseconds on Windows with Python 3.12.16.
The last column divides sorted-list time by optimized heap time.

| Tasks | Sorted list (ms) | Original heap (ms) | Optimized heap (ms) | List / heap |
| ---: | ---: | ---: | ---: | ---: |
| 10 | 0.0015 | 0.0030 | 0.0025 | 0.60x |
| 100 | 0.0195 | 0.0287 | 0.0252 | 0.77x |
| 1,000 | 0.3420 | 0.3307 | 0.2807 | 1.22x |
| 5,000 | 3.6975 | 2.1180 | 1.8964 | 1.95x |
| 10,000 | 11.3975 | 4.2617 | 3.8778 | 2.94x |
| 50,000 | 227.1634 | 22.3148 | 20.0129 | 11.35x |

At 50,000 tasks the optimized heap took 10.3% less time than the original
heap. The sorted list was faster at 10 and 100 entries. The first measured
size favoring the heap was 1,000. The crossover depends on the workload
and machine.

The sorted list uses binary search but can shift O(n) entries per insertion.
The custom binary max-heap takes O(log n) per insertion in the worst case.
It now skips the upward traversal when the new item already fits, otherwise
shifts smaller parents down and writes the new item into its final slot.
Removing the highest priority item takes O(1) for the list and O(log n)
for the heap.

Run `python benchmarks/scheduling.py` in the activated environment. Add
`--save` to update the [medians](reports/scheduling.csv) and
[raw trials](reports/scheduling_trials.csv). Each size uses a fresh queue
per run and identical prebuilt entries with priorities 1 through 10
(seed 42). After one warmup per implementation, nine trials rotate the
measurement order. Only insertion is timed. Every queue is then drained
and checked against descending priority with FIFO ties.

## Benchmark 2 - Worker scalability

One preloaded batch of 10,000 integer squares per configuration on local
Redis Streams, using independent Python 3.12 worker processes on Windows.
All 40,000 outputs matched their expected values.

| Workers | Batch (s) | Tasks/s | Mean (s) | P95 (s) | Worker CPU | Peak RSS (MiB) | Failed |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 49.77 | 200.91 | 24.99 | 46.86 | 21.82% | 43.58 | 0% |
| 2 | 25.81 | 387.47 | 12.48 | 24.36 | 38.50% | 87.15 | 0% |
| 4 | 14.46 | 691.72 | 7.65 | 13.77 | 85.49% | 174.34 | 0% |
| 8 | 10.59 | 944.43 | 5.43 | 10.16 | 140.34% | 347.38 | 0% |

Eight workers delivered 4.70 times the throughput of one. Doubling from
four to eight increased throughput by 36.5% at a cost of 173 MiB more
sampled worker memory. These short tasks emphasize Redis overhead. This
single run per configuration does not establish a production capacity limit.

The clock starts when the waiting workers are released. Each latency includes
queueing through successful acknowledgement. P95 is the 9,500th sorted
completion time. Publication, startup, result verification and teardown are
outside the timed interval. CPU sums user and system time across workers
divided by elapsed time (100% is one logical core). Peak memory is the
largest combined worker RSS sampled every 50 ms and may count shared pages
more than once. Both exclude the producer, Redis and Docker. The benchmark
uses the Redis-only worker path and checks worker identities, results and
empty pending and stream counts before cleaning up the isolated queue.

[Throughput and per-worker counts](reports/scalability.csv) and individual
completion times for [1](reports/latency_1.csv), [2](reports/latency_2.csv),
[4](reports/latency_4.csv) and [8](reports/latency_8.csv) workers are saved.
Run `python benchmarks/scalability.py --save` with Redis up and development
dependencies installed. Use `--smoke` alone for a quick two-configuration check.

## Concurrent execution

Register async functions with the same @app.task decorator. Call
`await app.run_concurrent(concurrency=4)` inside an event loop. Coroutines run
on that loop and synchronous functions use a thread pool. For CPU-heavy sync
functions, use `await app.run_concurrent(4, executor="process")`. Define process
functions at module scope, use pickleable inputs and results, and protect the
entry point with `if __name__ == "__main__":` on Windows.

One runner per app dispatches ready tasks in priority order. The default limit
of four covers both coroutine and pool calls. Results come back in dispatch
order. The runner checks for more ready work as tasks finish and exits when
idle. It does not sleep until future deadlines. Use nonblocking operations
inside coroutines and protect mutable data shared by thread functions.

Cancelling the runner leaves pending work queued and marks interrupted calls
CANCELLED. Already running thread or process functions can still produce side
effects. Shutdown waits for them. Sequential methods support coroutines outside
an event loop.

## Benchmark 3 - Execution models

Median wall time for eight tasks per batch over four trials on Windows
with Python 3.12.16. The concurrent modes use four slots. Each mode runs
first once. Timing includes executor creation and shutdown and excludes
task submission. Each output is checked after timing.

| Mode | Simulated I/O (s) | I/O speedup | CPU (s) | CPU speedup |
| --- | ---: | ---: | ---: | ---: |
| Sequential | 0.803 | 1.00x | 1.577 | 1.00x |
| AsyncIO | 0.221 | 3.63x | 1.601 | 0.99x |
| Threads | 0.204 | 3.93x | 1.433 | 1.10x |
| Processes | 1.590 | 0.51x | 2.314 | 0.68x |

The I/O simulation waits 100 ms per job using sleep or asyncio.sleep.
Threads and AsyncIO overlap the waits. Each CPU job sums the squares of
integers from zero through 1,999,999. The AsyncIO CPU variant runs that loop
directly in a coroutine without yielding. Threads had the lowest median in
both workloads here. CPU timings varied across trials, and the modest thread
advantage does not establish parallel execution of Python bytecode. Processes
were slower than sequential execution for these batches with fresh pools.
Larger workloads or reused pools may give different results.

Run `python benchmarks/execution.py --save` for the [summary](reports/execution.csv)
and [raw timings](reports/execution_trials.csv). Run
`python benchmarks/check_reports.py` to recompute the worker and execution
statistics from the saved samples.

## Distributed execution with Redis Streams

Run from the repository root. The Compose service binds to localhost on
port 16379 and uses a named volume for Redis append-only persistence.

```powershell
docker compose up -d redis
.\.venv\Scripts\python.exe -m examples.verify_workers
```

The verifier starts three subprocesses on a unique queue, checks the PID of
each worker against its heartbeat, validates 1,000 squares, checks pending
messages and stream length, and cleans up its workers and keys.
The [recorded run](reports/distributed.json) verified all 1,000 results across
three processes with no outstanding messages.

To run manually, activate the environment in each terminal with
`.\.venv\Scripts\Activate.ps1`. Start one worker per terminal.

```powershell
pyflux worker start --name worker-1
pyflux worker start --name worker-2
pyflux worker start --name worker-3
```

Run `python -m examples.distributed` in a fourth activated terminal.
Stop manual workers with Ctrl+C. Run `docker compose stop redis` when done.
To include the live Redis integration test, set `$env:PYFLUX_TEST_REDIS="1"`
before running pytest.

### Using your own tasks

Pass `--app mymodule:app` for an importable PyFlux instance with the same
registered functions as the producer. The default is pyflux.demo:app.
Use distinct worker names. Set PYFLUX_REDIS_URL and PYFLUX_QUEUE consistently
across producer and workers to override redis://127.0.0.1:16379/0 and default.

```python
from pyflux.broker.redis import RedisBroker
from examples.distributed import app

broker = RedisBroker()
task = app.submit("square", 12, priority=10)
app.publish_ready(broker)
print(broker.result(task.id))  # None until a worker finishes
```

Use JSON-compatible arguments and results. The producer orders eligible tasks
before publishing. Call publish_ready again when delayed tasks become due.
Workers default to one execution slot. Set a positive `--capacity` per
process for thread-safe I/O tasks. This works with `--durable` too. For example,
run these commands in separate terminals against the same queue.

```powershell
pyflux worker start --name small --capacity 1
pyflux worker start --name large --capacity 4
```

Together these workers can execute five calls at once. Each worker reads only
when a slot is free. A saturated worker leaves new tasks for available peers.
Capacity limits concurrent calls, without promising a fixed share of tasks.
Use unique worker names and size the slots for database and downstream limits.
Use separate processes for CPU-bound Python work.

Each worker refreshes its 15-second heartbeat every five seconds by default. The producer handle stays PUBLISHED. Read broker.result(id)
for SUCCESS or FAILED, the result, error and worker identity for up to 24 hours.
Workers store the outcome, acknowledge and remove the stream entry in a Redis
transaction. The stream is dedicated to one consumer group.

Use trusted producers and protect Redis access. Only unpublished work can be
cancelled. Use Redis 7 with the supplied Compose configuration.

## Fault tolerance

Run the crash demonstration from the project root with Redis running.

```powershell
.\.venv\Scripts\python.exe -m examples.verify_recovery
$env:PYFLUX_TEST_REDIS = "1"
.\.venv\Scripts\python.exe -m pytest -q
```

The [recovery report](reports/recovery.json) records a worker killed after
starting an invoice, a replacement worker completing the same task, and
the time from confirmed termination to observing the result. The demo uses
a 1.5-second lease on an isolated queue. The normal lease is 15 seconds.

Workers renew their execution leases and reset pending-message idle times
every five seconds by default. XAUTOCLAIM transfers idle messages. Only the
holder of the current lease token can commit a result, schedule a retry,
dead-letter a failure or acknowledge the message. Redis Lua scripts combine
each transition with its ownership check. Keep all workers on a queue
configured with the same lease duration.

Pass `max_retries=3` to app.submit for up to three extra distributed attempts.
The default is zero. This keyword is reserved and local execution does not
retry. Retry delays use equal jitter within 50-100% of the exponential
ceiling (2, 4, 8, 16, 32, then 60 seconds). Redis stores scheduled retries
in a sorted set. Workers promote due entries when polling. A crash replays
the interrupted attempt without consuming the function failure budget.
Repeated process crashes can therefore keep a task pending indefinitely.

Inspect outstanding deliveries with `broker.pending()` and terminal failures
with `broker.client.xrevrange(broker.dead, count=10)`. The dead-letter stream
retains payloads and errors until explicitly trimmed. Protect sensitive data.

Delivery is at least once. Publishing the same task ID again is suppressed
while active, including during retry delays, and for the 24-hour result
lifetime. A new submit creates a new ID. A worker can die after an external
write and before acknowledgement. Pass a stable business key such as an
invoice ID to the function and enforce uniqueness in the external system.

## Workflows and advanced algorithms

Run `python -m examples.workflow` from an activated environment. The
[example](examples/workflow.py) registers two lookups and a total function.

```python
from pyflux import PyFlux, Step, TokenBucket

app = PyFlux(limiter=TokenBucket(rate=10, capacity=2))


@app.task
def total(inputs):
    return sum(inputs.values())


app.task(abs)


async def invoice():
    tasks = await app.run_workflow(
        {
            "items": Step("abs", args=(-1200,)),
            "shipping": Step("abs", args=(-150,)),
            "invoice": Step("total", requires=("items", "shipping"), pass_inputs=True),
        },
        concurrency=2,
    )
    return tasks["invoice"].result
```

Workflow keys identify steps. Each Step names a registered function. Set
pass_inputs to supply an inputs keyword mapping prerequisite keys to results.
The returned dictionary contains a Task for each step. Failed branches skip
dependent steps while independent branches continue. Workflows use local
bounded execution and leave the ordinary queue untouched. Use
`topological_sort({"end": ["start"], "start": []})` from pyflux to validate
dependencies separately. Cycles raise CycleError before any step runs.

The optional limiter is shared across runs on the same app. Async runners
wait for tokens. Sequential drains and publish_ready stop when the budget
runs out. Invoke them again after refill. Publishing limits dispatch to Redis
and does not enforce a global rate across workers.

For local caching, import LRUCache from pyflux, create `cache = LRUCache(256)`,
and use `cache.put(key, value)` and `cache.get(key, default)`. Caching is
explicit so repeated calls with side effects still run. See the
[complexity and execution notes](docs/algorithms.md).

## Benchmark 4 - Cache performance

Median milliseconds per 10,000 operations. Ratios divide the list time by
the linked LRU time. Larger than one means the linked LRU was faster.

| Capacity | Hits list | Hits LRU | Ratio | Mixed list | Mixed LRU | Ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | 1.927 | 4.115 | 0.47x | 2.130 | 5.474 | 0.39x |
| 256 | 11.182 | 4.369 | 2.56x | 8.799 | 5.899 | 1.49x |
| 4,096 | 244.836 | 5.595 | 43.76x | 137.324 | 5.327 | 25.78x |

The simple list won at capacity 16. At larger capacities moving a key to
the front of the recency order is more expensive with a linear search.
The linked cache includes its normal lock overhead. The baseline is unlocked.
Both ran single-threaded with a full cache. Hits sample resident keys.
The mixed trace uses 70% reads and 30% writes over twice the capacity,
including misses, updates and evictions. Seed 42 generates identical inputs.
After one warmup per implementation, six paired trials alternate run order.
Read outputs and final values are checked against OrderedDict outside timing.

Run `python benchmarks/cache.py --save` for the [medians](reports/cache.csv)
and [paired samples](reports/cache_trials.csv).

## Benchmark 5 - Failure recovery

Each trial terminates a dedicated worker after an invoice starts and starts
a replacement on an isolated Redis queue. Timing starts after confirmed
termination and ends when Redis acknowledges the recovered result.
All six tasks started twice, returned the expected invoice ID on the
replacement worker and left no pending or unread entries.

| Lease | Detect and reclaim | Acquire new lease | Execute and acknowledge | Total |
| --- | ---: | ---: | ---: | ---: |
| 1.5 s (test) | 1,578.552 ms | 1.279 ms | 6.216 ms | 1,584.930 ms |
| 15 s (default) | 15,839.655 ms | 1.579 ms | 20.612 ms | 15,863.750 ms |

Each column is the median of three trials per setting, so phase medians
need not sum to the median total. Redis XAUTOCLAIM detects and reassigns
the stale message together. That first interval includes replacement startup,
waiting for eligibility and polling. It measures recovery of a pending
message, independent of heartbeat expiry. A shorter lease leaves less room
for slow renewals and can lead to duplicate execution. The default remains
15 seconds. Keep external operations idempotent.

Run `python -m benchmarks.recovery --save` from the project root with Redis
running. The benchmark stops only its own test processes. See the
[medians](reports/recovery.csv) and [per-crash records](reports/recovery_trials.csv).
Run `python benchmarks/check_reports.py` to verify saved results for all five benchmarks.

## PostgreSQL, REST API and Python SDK

Start from the repository root. The demo assumes a trusted local machine.
The API has no authentication. Keep it bound to loopback. The Compose
password is for local development only.

```powershell
uv sync
docker compose up -d --wait redis postgres
.\.venv\Scripts\python.exe -m uvicorn examples.api:api --host 127.0.0.1 --port 8000
```

In a second PowerShell terminal start the durable worker.

```powershell
.\.venv\Scripts\pyflux.exe worker start --durable --name api-1 --app examples.distributed:app
```

In a third terminal run the [SDK example](examples/api_client.py).

```powershell
.\.venv\Scripts\python.exe -m examples.api_client
```

Open [interactive API docs](http://127.0.0.1:8000/docs) while the server runs.
The example registers square. To use your own functions create an importable
PyFlux instance, decorate trusted functions with @app.task, and give the same
instance to pyflux.api.server.create_api and the worker's --app option.
The HTTP body accepts registered function names and JSON data only.

```python
from pyflux.sdk import Client

with Client("http://127.0.0.1:8000") as client:
    task_id = client.submit("square", 12, max_retries=2)
    print(client.task(task_id))
    print(client.wait(task_id, timeout=30))  # SUCCESS with result 144
    run = client.workflow(
        {
            "first": {"name": "square", "args": [2]},
            "second": {"name": "square", "args": [3], "requires": ["first"]},
        }
    )
    print(client.wait(run["tasks"]["second"]))
```

| HTTP | SDK | Behavior |
| --- | --- | --- |
| POST /tasks | submit | Accept name, args, kwargs, priority, delay in seconds and max_retries |
| GET /tasks | tasks | Page through tasks with limit and offset |
| GET /tasks/{id} | task | Inspect state and attempt history |
| GET /tasks/{id}/result | result, wait | Return 202 while incomplete and 200 for a terminal state |
| POST /tasks/{id}/cancel | cancel | Stop waiting, pending or published work before execution |
| POST /tasks/{id}/retry | retry | Requeue a failed or cancelled task with satisfied prerequisites |
| GET /workers | workers | Report durable worker heartbeats and online status |
| POST /workflows | workflow | Submit a steps mapping and return workflow and task IDs |
| GET /health | health | Check PostgreSQL and Redis |
| GET /metrics | Prometheus | Prometheus text exposition |
| GET /metrics/json | metrics | Read JSON counts by state and unpublished event count |

Workflow dependencies control ordering. Steps use explicit arguments and
only roots support delays. Failed or cancelled prerequisites skip descendants.
A manual retry restarts just the selected task. Resubmit a workflow to rerun
skipped branches. The SDK raises httpx.HTTPStatusError for HTTP errors and
returns a terminal record for task failures.

### Persistence and delivery

The API and durable worker run Alembic upgrades at startup. To upgrade separately,
set `PYFLUX_DATABASE_URL` and run `uv run pyflux migrate`. Back up the database
before deployment. The migration role needs schema creation privileges for tables
and indexes. A PostgreSQL transaction lock serializes concurrent upgrades.

The [initial revision](src/pyflux/storage/migrations/versions/v0001_initial.py)
creates seven tables and two indexes, or adopts the matching unversioned PyFlux
schema in place. It assumes existing definitions match the original schema.
Alembic records the applied revision in `alembic_version`. The baseline has no
destructive downgrade. Restore a backup for rollback.

### Prometheus

Scrape the API at `/metrics`. Existing JSON callers should switch to
`/metrics/json`. The Python SDK still exposes `client.metrics()`. Each scrape
reads PostgreSQL and reports the current durable task counts as
`pyflux_tasks{status="SUCCESS"}` and other states, including zero counts.
`pyflux_outbox_pending` counts open events awaiting publication, including
delayed events. API replicas sharing one database report the same gauges.

```yaml
scrape_configs:
  - job_name: pyflux
    static_configs:
      - targets: ["127.0.0.1:8000"]
```

### Delivery guarantees

PostgreSQL stores task state, attempts, results, heartbeats,
workflow edges and outbox entries. The API commits each submission with its
ready events, then a background thread publishes due events by priority.
Redis deduplicates publication by event ID. The worker fetches the payload
from PostgreSQL, commits the result and any newly ready events before
acknowledging Redis. A closed event can be acknowledged again safely.
Automatic retries use the same jittered backoff as the Redis worker.
Terminal failures for durable tasks are recorded in PostgreSQL. External
side effects still require idempotency if execution stops before commit.

Run the API to drain the outbox. Use a dedicated queue for each database and
registry. Keep ordinary Redis workers off this queue. API and worker must
share PYFLUX_DATABASE_URL, PYFLUX_REDIS_URL and PYFLUX_API_QUEUE (default api).
PostgreSQL defaults to postgresql://pyflux:pyflux_dev@127.0.0.1:15432/pyflux.
Set PYFLUX_POSTGRES_PASSWORD before first Compose startup to customize the
password and update the connection URL accordingly. The named volume retains
data across restarts. Existing in-memory and Redis-only tasks are separate.

Run all integration tests against the development services. The API tests
use unique temporary schemas and queues and require schema creation rights.

```powershell
$env:PYFLUX_TEST_REDIS = "1"
$env:PYFLUX_TEST_DATABASE = "1"
.\.venv\Scripts\python.exe -m pytest -q
```


## Locust API load tests

Install development dependencies with `uv sync --locked`. The isolated smoke
test starts a temporary API and a two-slot durable worker. It requires local
PostgreSQL and Redis, creates a separate schema and queue, and cleans them up.

```powershell
docker compose up -d --wait
$env:PYFLUX_TEST_DATABASE = "1"
$env:PYFLUX_TEST_LOCUST = "1"
uv run python -m pytest -s -q tests/integration/test_api.py::test_locust
```

For a longer run against a dedicated demo API and durable worker, run the
following command. This creates persistent task records on the target API.

```powershell
uv run locust -f benchmarks/locustfile.py --host http://127.0.0.1:8000 --headless -u 20 -r 4 -t 60s --stop-timeout 20 --csv reports/locust
```

Each user executes four square tasks and cancels one delayed task per five
iterations. The test checks returned values, treats HTTP 202 as pending and
fails a poll still pending after ten seconds. [Sample results](reports/locust_stats.csv)
from a 10-second run with four users and one two-slot worker show 192 HTTP
requests, zero failures and a 46 ms P95 response time, including individual polls. They do not measure
end-to-end task latency or maximum sustainable throughput.

## Development and licensing

The Typer CLI exposes `pyflux migrate` and `pyflux worker start`. SQLAlchemy
Core runs monitoring queries and provides Alembic connections. Psycopg
executes the transactional task and outbox operations. Run
`uv run pytest tests/unit/test_benchmarks.py --benchmark-only` for a quick
pytest-benchmark comparison of heap and sorted-list insertion.

PyFlux Engine is licensed under the [Apache License 2.0](LICENSE).
