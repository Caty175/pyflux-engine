from time import monotonic, sleep
from typing import Any, Self

import httpx


class Client:
    """Synchronous PyFlux HTTP client."""

    def __init__(self, url: str = "http://127.0.0.1:8000", *, timeout: float = 10):
        self.http = httpx.Client(base_url=url, timeout=timeout)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def close(self) -> None:
        self.http.close()

    def _post(self, path: str, body: Any = None) -> dict[str, Any]:
        return dict(self.http.post(path, json=body).raise_for_status().json())

    def submit(
        self,
        name: str,
        *args: Any,
        kwargs: dict[str, Any] | None = None,
        priority: int = 5,
        delay: float = 0,
        max_retries: int = 0,
    ) -> str:
        response = self._post(
            "/tasks",
            {
                "name": name,
                "args": args,
                "kwargs": kwargs or {},
                "priority": priority,
                "delay": delay,
                "max_retries": max_retries,
            },
        )
        return str(response["id"])

    def tasks(self, limit: int = 100, offset: int = 0) -> list[dict[str, Any]]:
        return list(
            self.http.get("/tasks", params={"limit": limit, "offset": offset})
            .raise_for_status()
            .json()
        )

    def task(self, task_id: str) -> dict[str, Any]:
        return dict(self.http.get(f"/tasks/{task_id}").raise_for_status().json())

    def result(self, task_id: str) -> dict[str, Any]:
        return dict(self.http.get(f"/tasks/{task_id}/result").raise_for_status().json())

    def wait(self, task_id: str, timeout: float = 30) -> dict[str, Any]:
        deadline = monotonic() + timeout
        while True:
            record = self.result(task_id)
            if record["status"] in {"SUCCESS", "FAILED", "CANCELLED", "SKIPPED"}:
                return record
            if monotonic() >= deadline:
                raise TimeoutError(task_id)
            sleep(0.1)

    def cancel(self, task_id: str) -> dict[str, Any]:
        return self._post(f"/tasks/{task_id}/cancel")

    def retry(self, task_id: str) -> dict[str, Any]:
        return self._post(f"/tasks/{task_id}/retry")

    def workflow(self, steps: dict[str, Any]) -> dict[str, Any]:
        return self._post("/workflows", {"steps": steps})

    def workers(self) -> list[dict[str, Any]]:
        return list(self.http.get("/workers").raise_for_status().json())

    def health(self) -> dict[str, Any]:
        return dict(self.http.get("/health").raise_for_status().json())

    def metrics(self) -> dict[str, Any]:
        return dict(self.http.get("/metrics/json").raise_for_status().json())
