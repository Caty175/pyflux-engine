from pyflux.sdk import Client

if __name__ == "__main__":
    with Client() as client:
        task_id = client.submit("square", 12)
        print(task_id, client.task(task_id)["status"])
        print(client.wait(task_id))
