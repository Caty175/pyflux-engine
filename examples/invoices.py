from pyflux import PyFlux

app = PyFlux()


@app.task
def generate_invoice(order_id: int) -> str:
    print(f"[RUNNING] Generating invoice for order {order_id}")
    return f"Invoice generated for order {order_id}"


if __name__ == "__main__":
    print(f"[REGISTERED] {generate_invoice.__name__}")
    invoice = app.submit("generate_invoice", 12345)
    print(f"[SUBMITTED] Task {invoice.id}")
    app.run_next()
    print(f"[{invoice.status}] Task {invoice.id}")
    print(f"[RESULT] {invoice.error or invoice.result}")
