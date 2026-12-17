import asyncio

from pyflux import PyFlux, Step, TokenBucket

app = PyFlux(limiter=TokenBucket(rate=10, capacity=2))


@app.task
async def lookup(value):
    await asyncio.sleep(0.05)
    return value


@app.task
def total(inputs):
    return sum(inputs.values())


async def main():
    steps = {
        "items": Step("lookup", args=(1200,)),
        "shipping": Step("lookup", args=(150,)),
        "invoice": Step("total", requires=("items", "shipping"), pass_inputs=True),
    }
    tasks = await app.run_workflow(steps, concurrency=2)
    for key, task in tasks.items():
        print(key, task.status, task.result)


if __name__ == "__main__":
    asyncio.run(main())
