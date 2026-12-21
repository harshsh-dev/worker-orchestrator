"""One worker and one workflow of two blocks. Start an orchestrator, then run this file."""

from worker_orchestrator import Client, Worker, sequence

client = Client.from_env()  # ORCH_URL and API_TOKEN
worker = Worker(client, "greetings")


@worker.on("load")
def load(ctx):
    return {"name": ctx.input["name"]}


@worker.on("greet")
def greet(ctx):
    return f"Hello, {ctx.results['load']['name']}!"


with worker:
    task = client.run("greetings", {"name": "Ada"}, plan=sequence("load", "greet"))
    print(task.result["greet"])
