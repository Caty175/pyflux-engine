from pyflux import PyFlux

JOBS = [
    ("Clean cache", 1),
    ("Send email", 5),
    ("Generate report", 2),
    ("Process payment", 10),
    ("Update inventory", 7),
]


def demo():
    priority = True
    while True:
        app = PyFlux()
        app.task(str)
        pending = {}
        for job, rank in JOBS:
            task = app.submit("str", job, priority=rank if priority else 5)
            pending[task.id] = (job, rank)
        while True:
            print("\nPriority" if priority else "\nFIFO")
            jobs = list(pending.values())
            if priority:
                jobs.sort(key=lambda item: -item[1])
            for job, rank in jobs:
                print(f"{rank:2}  {job}")
            action = input("Enter = next, m = switch mode, r = reset, q = quit > ")
            if action == "q":
                return
            if action == "m":
                priority = not priority
                break
            if action == "r":
                break
            if done := app.run_next():
                pending.pop(done.id)
                print("Completed:", done.result)
            else:
                print("Queue empty")


if __name__ == "__main__":
    demo()
