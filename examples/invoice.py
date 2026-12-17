"""Start a worker with pyflux worker start --name invoice --app examples.invoice:app."""

import os

from pyflux import PyFlux

app = PyFlux(
    broker_url=os.getenv("PYFLUX_REDIS_URL", "redis://127.0.0.1:16379/0"),
    queue=os.getenv("PYFLUX_INVOICE_QUEUE", "invoices"),
)


@app.task(priority=5, max_retries=3)
def generate_invoice(order_id: int) -> dict[str, int]:
    return {"invoice": order_id}


if __name__ == "__main__":
    task = generate_invoice.delay(12345)
    print(task.id)
    print(task.status())
    print(task.result(timeout=30))
