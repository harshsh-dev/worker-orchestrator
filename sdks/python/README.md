# Python SDK

Python 3.9 or newer, no dependencies.

```sh
pip install "git+https://github.com/harshsh-dev/worker-orchestrator@v0.2.0#subdirectory=sdks/python"
```

```python
from worker_orchestrator import Client, Worker, sequence

client = Client("http://localhost:8080")  # token="..." if the server has one
# With standbys, all addresses: Client("http://orch-a:8080,http://orch-b:8080")
worker = Worker(client, "greetings")

@worker.on("load")
def load(ctx):
    return {"name": ctx.input["name"]}

@worker.on("greet")
def greet(ctx):
    return f"Hello, {ctx.results['load']['name']}!"

with worker:  # a service calls worker.run(), which works until SIGTERM
    task = client.run("greetings", {"name": "Ada"}, plan=sequence("load", "greet"))
    print(task.result["greet"])
```

Handlers run in threads (`concurrency`, 50 by default) and may be `async`; each one then has its own
event loop. For work that keeps the CPU busy, start several worker processes instead.

[What all SDKs have in common](https://github.com/harshsh-dev/worker-orchestrator/blob/main/sdks/README.md)
