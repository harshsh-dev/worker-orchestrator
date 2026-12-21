"""Every SDK must pass this: usage crash.py <command that starts its conformance worker>

1. Speed: workflows of 3 blocks one after another, no work in them.
2. Network: the connection to the orchestrator breaks while workflows run. Nothing may run twice.
3. Crash: the worker is killed three times. Every workflow must still end correctly, and only
   what a killed worker was just doing may run twice.

In 2 and 3 every third workflow fails at its last block and runs an on_failure step.

Needs ORCH_URL, API_TOKEN if the server has one, and the Python SDK in PYTHONPATH.
"""

import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections import Counter
from urllib.parse import urlsplit

from worker_orchestrator import Client, sequence

CONCURRENCY = 32  # of the workers
PLAN = sequence("load", "double", "save")
FAILS = sequence("load", "double", "refuse")


class Proxy:
    """Passes connections on to the orchestrator until told to break them."""

    def __init__(self, target):
        self.target, self.up, self.open = target, True, set()
        self.listener = socket.create_server(("127.0.0.1", 0), backlog=256)
        self.url = f"http://127.0.0.1:{self.listener.getsockname()[1]}"
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            a, _ = self.listener.accept()
            if not self.up:
                a.close()
                continue
            b = socket.create_connection(self.target)
            self.open |= {a, b}
            for pair in ((a, b), (b, a)):
                pair[0].setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                threading.Thread(target=self.copy, args=pair, daemon=True).start()

    def copy(self, a, b):
        try:
            while data := a.recv(65536):
                b.sendall(data)
        except OSError:
            pass
        for s in (a, b):
            self.open.discard(s)
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def outage(self, seconds):
        self.up = False
        for s in list(self.open):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        time.sleep(seconds)
        self.up = True


def main():
    command = sys.argv[1:]
    client = Client.from_env()
    url = urlsplit(os.environ["ORCH_URL"])
    proxy = Proxy((url.hostname, url.port))
    queue = f"conformance-{uuid.uuid4().hex[:12]}"
    client.configure_queue(queue, lease_ms=2000, max_attempts=20, retry_backoff_ms=20)
    effects = tempfile.NamedTemporaryFile("r", prefix="effects-")
    env = {**os.environ, "EFFECTS": effects.name, "WORK_MS": "10"}

    def start(through_proxy=False):
        e = {**env, "ORCH_URL": proxy.url} if through_proxy else env
        return subprocess.Popen([*command, queue], env=e)

    def submit(count):
        return [
            client.submit(
                queue, {"n": n, "steps": True}, plan=FAILS if n % 3 == 0 else PLAN, on_failure="undo"
            ).id
            for n in range(count)
        ]

    def finish(ids, twice):
        """Waits for the workflows and checks them. Returns how many steps ran twice."""
        end = time.monotonic() + 60
        for n, id in enumerate(ids):
            while not (task := client.get(id)).done:
                assert time.monotonic() < end, f"{id} is still {task.state}"
                time.sleep(0.02)
            if n % 3 == 0:
                assert (task.state, task.error) == ("failed", "block refuse failed: refused"), task
                refused = next(b["run_id"] for b in task.blocks if b["name"] == "refuse")
                undo = {"undid": 2 * n, "key": f"{refused}:first"}
                assert task.result == {"load": {"n": n}, "double": 2 * n, "undo": undo}, task
            else:
                assert task.state == "succeeded", task
                assert task.result == {"load": {"n": n}, "double": 2 * n, "save": 2 * n + 1}, task
        effects.seek(0)
        ran = Counter(effects.read().split())
        os.truncate(effects.name, 0)
        expected = sum(4 if n % 3 == 0 else 2 for n in range(len(ids)))
        assert len(ran) == expected, f"{len(ran)} different steps ran, expected {expected}"
        extra = sum(ran.values()) - len(ran)
        assert extra <= twice, f"{extra} steps ran twice, expected at most {twice}"
        return extra

    worker = start()
    try:
        for _ in range(300):  # warm up
            client.run(queue, {"n": 1}, plan=PLAN)
        times = []
        for n in range(1000):
            t = time.perf_counter()
            task = client.run(queue, {"n": n}, plan=PLAN)
            times.append((time.perf_counter() - t) * 1000)
            assert task.result["save"] == 2 * n + 1, task
        times.sort()
        print(f"speed: 3 blocks in {times[500]:.1f} ms (p50), {times[990]:.1f} ms (p99)")
        worker.terminate()
        assert worker.wait(10) in (0, 143, -15), f"exit code {worker.returncode} after SIGTERM"

        worker = start(through_proxy=True)
        ids = submit(1500)
        for _ in range(3):
            time.sleep(0.4)
            proxy.outage(0.5)
        finish(ids, twice=0)
        print("network: 3 outages, all 1500 workflows correct, nothing ran twice")
        worker.terminate()
        worker.wait(10)

        ids = submit(1500)
        kills = 3
        worker = start()
        for _ in range(kills):
            # Kill it in the middle of work, however long it takes to start.
            seen = os.path.getsize(effects.name)
            while os.path.getsize(effects.name) < seen + 20_000:
                assert worker.poll() is None, "the worker ended"
                time.sleep(0.005)
            worker.kill()
            worker.wait()
            worker = start()
        extra = finish(ids, twice=kills * CONCURRENCY)
        print(f"crash: {kills} kills, all 1500 workflows correct, {extra} of 4000 steps ran twice")
    finally:
        worker.kill()


if __name__ == "__main__":
    main()
