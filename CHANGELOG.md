# Changelog

## 0.1.0

Initial release for local development and trusted deployments.

- Schedule registered Python functions by priority with FIFO ties, delays, aging, rate limits and cancellation.
- Execute locally with AsyncIO, threads or processes. Validate dependency graphs before starting workflows.
- Distribute tasks with Redis Streams, renewable leases, retry backoff, dead letters and stale-worker protection.
- Persist API submissions, outcomes, attempts and workflow edges in PostgreSQL with transactional publication.
- Use the FastAPI service and synchronous Python SDK for remote submission and monitoring.
- Submit decorated tasks with .delay() and monitor Prometheus metrics.
- Configure worker capacity through Typer and upgrade PostgreSQL with Alembic.
- Run five reproducible benchmarks, pytest-benchmark comparisons, Locust load tests and profiling.

The wheel includes a registered square task for the default worker and a
typing marker. Task records use slots. Store custom metadata separately and
use dataclasses.fields or dataclasses.asdict for introspection.

Delivery is at least once. External writes require idempotency. The example
HTTP service has no authentication and should stay on loopback. Back up PostgreSQL before upgrading. Alembic adopts the matching original schema in place.
