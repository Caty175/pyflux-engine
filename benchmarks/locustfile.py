"""Run against the PyFlux demo API with a durable square worker."""

from random import randint
from time import monotonic

from gevent import sleep
from locust import HttpUser, between, task


class PyFluxUser(HttpUser):
    wait_time = between(0.1, 0.3)

    def submit(self, value, delay=0):
        with self.client.post(
            "/tasks",
            json={"name": "square", "args": [value], "delay": delay},
            catch_response=True,
            timeout=5,
        ) as response:
            if response.status_code != 202:
                response.failure(f"Submission returned {response.status_code}")
                return None
            task_id = response.json().get("id")
            if not task_id:
                response.failure("Missing task ID")
            return task_id

    @task
    def lifecycle(self):
        # Cover both paths even in short smoke tests.
        self.iteration = (getattr(self, "iteration", 0) + 1) % 5
        if self.iteration == 2:
            self.cancel_delayed()
        else:
            self.execute_square()

    def execute_square(self):
        value = randint(1, 1000)
        task_id = self.submit(value)
        if not task_id:
            return
        deadline = monotonic() + 10
        while True:
            sleep(0.15)
            with self.client.get(
                f"/tasks/{task_id}/result",
                name="/tasks/{id}/result",
                catch_response=True,
                timeout=5,
            ) as response:
                if response.status_code == 202:
                    if monotonic() < deadline:
                        continue
                    response.failure("Task still pending after 10 seconds")
                elif response.status_code == 200:
                    record = response.json()
                    if (
                        record.get("status") != "SUCCESS"
                        or record.get("result") != value**2
                    ):
                        response.failure("Wrong task outcome")
                else:
                    response.failure(f"Result returned {response.status_code}")
                return

    def cancel_delayed(self):
        task_id = self.submit(2, delay=60)
        if task_id:
            with self.client.post(
                f"/tasks/{task_id}/cancel",
                name="/tasks/{id}/cancel",
                catch_response=True,
                timeout=5,
            ) as response:
                if (
                    response.status_code != 200
                    or response.json().get("status") != "CANCELLED"
                ):
                    response.failure("Delayed task was not cancelled")
