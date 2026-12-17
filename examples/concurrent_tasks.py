import asyncio
from time import perf_counter

from pyflux import PyFlux

app = PyFlux()


@app.task
async def request(index):
    await asyncio.sleep(2)
    return f"Finished request {index}"


async def main():
    for index in range(4):
        app.submit("request", index)
    start = perf_counter()
    for task in await app.run_concurrent(concurrency=4):
        print(task.result)
    print(f"Elapsed {perf_counter() - start:.2f} seconds")


if __name__ == "__main__":
    asyncio.run(main())
