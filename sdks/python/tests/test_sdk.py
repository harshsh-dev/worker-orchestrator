"""Runs against a real orchestrator: ORCH_URL, and API_TOKEN if it has one."""

import os
import threading
import time
import unittest
import uuid

from worker_orchestrator import (
    ApiError, Client, FatalError, TaskFailed, TaskTimeout, TransportError, Worker, block, parallel, retry_policy,
    sequence,
)


@unittest.skipUnless(os.environ.get("ORCH_URL"), "needs ORCH_URL")
class SdkTest(unittest.TestCase):
    def setUp(self):
        self.client = Client.from_env()
        self.queue = f"py-{uuid.uuid4().hex[:12]}"
        self.client.configure_queue(self.queue, retry_backoff_ms=10, lease_ms=1000, max_attempts=3)
        self.worker = Worker(self.client, self.queue, concurrency=16)
        self.addCleanup(self.client.close)
        self.addCleanup(self.worker.stop)

    def test_plain_task(self):
        self.worker.on(self.queue, lambda ctx: {"got": ctx.payload, "same": ctx.input == ctx.payload})
        self.worker.start()
        task = self.client.run(self.queue, {"a": [1, "ü"]})
        self.assertEqual(task.result, {"got": {"a": [1, "ü"]}, "same": True})

    def test_batch_submit(self):
        seen = []
        self.worker.on(self.queue, lambda ctx: seen.append(ctx.payload) or ctx.payload)
        tasks = [{"queue": self.queue, "payload": i} for i in range(1500)]
        tasks[700] = {"queue": self.queue, "payload": 700, "on_failure": block("undo")}  # no plan
        tasks.append({"queue": self.queue, "payload": "once", "idempotency_key": "k"})
        tasks.append({"queue": self.queue, "payload": "once", "idempotency_key": "k"})
        results = self.client.submit_batch(tasks)
        self.assertEqual(len(results), 1502)
        self.assertIsInstance(results[700], ApiError)
        self.assertEqual(results[700].status, 400)
        self.assertEqual(results[1500].id, results[1501].id)
        self.assertFalse(results[1501].created)
        self.worker.start()
        deadline = time.time() + 20
        while len(seen) < 1500 and time.time() < deadline:
            time.sleep(0.05)
        self.assertEqual(sorted(p for p in seen if p != "once"), [i for i in range(1500) if i != 700])

    def test_plan_passes_input_payload_and_results(self):
        self.worker.on("a", lambda ctx: ctx.input["n"] + 1)

        @self.worker.on("b")
        async def b(ctx):
            return ctx.results["a"] * ctx.payload

        self.worker.on("c", lambda ctx: ctx.results["a"] * 100)
        self.worker.on("d", lambda ctx: [ctx.results["b"], ctx.results["c"]])
        self.worker.start()
        plan = sequence("a", parallel(block("b", payload=10), "c"), "d")
        task = self.client.run(self.queue, {"n": 1}, plan=plan)
        self.assertEqual(task.result["d"], [20, 200])
        self.assertEqual([b["state"] for b in task.blocks], ["succeeded"] * 4)

    def test_errors_are_retried_but_fatal_ones_are_not(self):
        attempts = []

        def flaky(ctx):
            attempts.append(ctx.attempt)
            if ctx.attempt < 3:
                raise ValueError("not\0yet")
            return "ok"

        def fatal(ctx):
            attempts.append(ctx.attempt)
            raise FatalError("no such order")

        self.worker.on("flaky", flaky)
        self.worker.on("fatal", fatal)
        self.worker.on("bad", lambda ctx: object())
        self.worker.start()
        self.assertEqual(self.client.run(self.queue, plan=block("flaky")).result, {"flaky": "ok"})
        self.assertEqual(attempts, [1, 2, 3])
        attempts.clear()
        with self.assertRaises(TaskFailed) as e:
            self.client.run(self.queue, plan=sequence("fatal", "flaky"))
        self.assertIn("no such order", e.exception.task.error)
        self.assertEqual(attempts, [1])
        with self.assertRaisesRegex(TaskFailed, "not JSON"):
            self.client.run(self.queue, plan=block("bad"))
        with self.assertRaisesRegex(TaskFailed, "no handler"):
            self.client.run(self.queue, plan=block("nobody"))

    def test_retry_policies(self):
        attempts = []

        class ValidationError(Exception):
            pass

        def check(ctx):
            attempts.append(ctx.attempt)
            raise ValidationError("amount < 0")

        def flaky(ctx):
            attempts.append(ctx.attempt)
            if ctx.attempt < 4:
                raise TimeoutError("slow")
            return ctx.attempt

        self.worker.on("check", check)
        self.worker.on("flaky", flaky)
        self.worker.start()
        # The worker reports "ValidationError: amount < 0"; the policy makes it final.
        task_policy = retry_policy(initial_ms=5, non_retryable_errors=["ValidationError"])
        with self.assertRaises(TaskFailed) as e:
            self.client.run(self.queue, plan=block("check"), retry=task_policy)
        self.assertEqual(attempts, [1])
        self.assertEqual(e.exception.task.retry["non_retryable_errors"], ["ValidationError"])
        # The block allows more attempts than the queue's 3, with the task's 5 ms first wait.
        attempts.clear()
        plan = block("flaky", retry=retry_policy(max_attempts=4, multiplier=1.0))
        task = self.client.run(self.queue, plan=plan, retry=task_policy)
        self.assertEqual(task.result, {"flaky": 4})
        self.assertEqual(attempts, [1, 2, 3, 4])
        # Details show the policy in effect, and when a waiting task retries.
        waiting = self.client.submit(self.queue, retry=retry_policy(initial_ms=60_000, max_attempts=2))
        self.assertEqual(
            self.client.get(waiting.id).retry,
            {"initial_ms": 60_000, "multiplier": 2.0, "max_ms": 60_000, "max_attempts": 2},
        )
        with self.assertRaisesRegex(ApiError, "retry.multiplier"):
            self.client.submit(self.queue, retry=retry_policy(multiplier=0.5))

    def test_on_failure_steps(self):
        def charge(ctx):
            ctx.sub_block("card", lambda key: "tx-1")
            raise FatalError("no answer")

        self.worker.on("load", lambda ctx: ctx.failure)
        self.worker.on("charge", charge)
        self.worker.on("refund", lambda ctx: [
            ctx.failure.cancelled, ctx.failure.error, ctx.failure.blocks[0].name,
            ctx.failure.blocks[0].sub_blocks, ctx.input,
        ])
        self.worker.start()
        with self.assertRaises(TaskFailed) as e:
            self.client.run(self.queue, 5, plan=sequence("load", "charge"), on_failure="refund")
        error = "block charge failed: no answer"
        self.assertEqual(e.exception.task.error, error)
        refund = e.exception.task.result["refund"]
        self.assertEqual(refund, [False, error, "charge", {"card": "tx-1"}, 5])
        task = self.client.run(self.queue, plan="load", on_failure="refund")
        self.assertEqual(task.result, {"load": None})

    def test_sub_blocks_resume(self):
        ran = []

        def ship(ctx):
            first = ctx.sub_block("pick", lambda key: ran.append(key) or (1, 2))
            if ctx.attempt == 1:
                raise RuntimeError("crash")
            return [first, ctx.sub_block("pack", lambda key: ran.append(key) or "packed")]

        self.worker.on(self.queue, ship)
        self.worker.start()
        task = self.client.run(self.queue)
        self.assertEqual(task.result, [[1, 2], "packed"])
        self.assertEqual(ran, [f"{task.id}:pick", f"{task.id}:pack"])

    def test_heartbeats_keep_a_long_task(self):
        def slow(ctx):
            time.sleep(2.5)  # the lease is 1 s
            return ctx.attempt

        self.worker.on(self.queue, slow)
        self.worker.start()
        self.assertEqual(self.client.run(self.queue).result, 1)

    def test_a_hung_attempt_times_out_although_it_heartbeats(self):
        self.worker.on(self.queue, lambda ctx: time.sleep(3) or "late")
        self.worker.start()
        with self.assertRaises(TaskFailed) as err:
            self.client.run(self.queue, timeout_ms=1500, max_attempts=1, timeout=10)
        self.assertIn("timeout_ms (1500 ms)", err.exception.task.error)

    def test_a_sleep_frees_the_worker_and_resumes_after_it(self):
        runs, charges = [], []

        def nap(ctx):
            runs.append(ctx.attempt)
            ctx.sub_block("charge", lambda key: charges.append(key) or "ok")
            ctx.sleep("cool-down", 1.5)
            return ctx.attempt

        self.worker.on(self.queue, nap)
        self.worker.start()
        started = time.monotonic()
        task = self.client.submit(self.queue)
        while self.client.get(task.id).state != "sleeping":
            self.assertLess(time.monotonic() - started, 5)
            time.sleep(0.05)
        done = self._wait(task.id)
        self.assertEqual(done.state, "succeeded")
        self.assertGreaterEqual(time.monotonic() - started, 1.5)
        self.assertEqual(done.result, 1, "a sleep is not a retry")
        self.assertEqual((runs, len(charges)), ([1, 1], 1))

    def test_a_delayed_task_waits_as_sleeping(self):
        self.worker.on(self.queue, lambda ctx: "ran")
        self.worker.start()
        started = time.monotonic()
        task = self.client.submit(self.queue, delay_ms=1000)
        self.assertEqual(task.state, "sleeping")
        done = self._wait(task.id)
        self.assertEqual(done.result, "ran")
        self.assertGreaterEqual(time.monotonic() - started, 1.0)

    def _wait(self, task_id):
        until = time.monotonic() + 10
        while True:
            task = self.client.get(task_id)
            if task.done or time.monotonic() > until:
                return task
            time.sleep(0.05)

    def test_cancel_reaches_the_handler(self):
        started, stopped = threading.Event(), threading.Event()

        def wait(ctx):
            started.set()
            if ctx.wait_cancelled(10):
                stopped.set()

        self.worker.on(self.queue, wait)
        self.worker.start()
        with self.assertRaises(TaskTimeout) as late:
            self.client.run(self.queue, timeout=0.3)
        self.assertTrue(started.wait(5))
        self.client.cancel(late.exception.task.id)
        self.assertTrue(stopped.wait(5))

    def test_one_key_runs_in_order(self):
        seen, busy = [], threading.Lock()

        def handler(ctx):
            self.assertTrue(busy.acquire(blocking=False), "two at once")
            time.sleep(0.005)
            seen.append(ctx.payload)
            busy.release()

        self.worker.on(self.queue, handler)
        self.worker.start()
        for i in range(20):
            last = self.client.submit(self.queue, i, concurrency_key="k", idempotency_key=f"{self.queue}-{i}")
        again = self.client.submit(self.queue, 0, idempotency_key=f"{self.queue}-19")
        self.assertEqual((again.id, again.created), (last.id, False))
        while not self.client.get(last.id).done:
            time.sleep(0.02)
        self.assertEqual(seen, list(range(20)))

    def test_stop_finishes_running_work_quickly(self):
        self.worker.on(self.queue, lambda ctx: time.sleep(0.5) or "done")
        self.worker.start()
        time.sleep(0.2)
        task = self.client.submit(self.queue)
        time.sleep(0.2)
        started = time.monotonic()
        self.assertTrue(self.worker.stop())
        self.assertLess(time.monotonic() - started, 3)
        self.assertEqual(self.client.get(task.id).result, "done")

    def test_client_errors(self):
        with self.assertRaises(ApiError) as e:
            self.client.submit("not a queue name")
        self.assertEqual(e.exception.status, 400)
        with self.assertRaises(ValueError):
            self.client.submit(self.queue, float("nan"))
        with self.assertRaises(TransportError):
            Client("http://127.0.0.1:1").get("x")
        if os.environ.get("API_TOKEN"):
            with self.assertRaises(ApiError) as e:
                Client(os.environ["ORCH_URL"], token="wrong").queues()
            self.assertEqual(e.exception.status, 401)


if __name__ == "__main__":
    unittest.main()


class SubmitBodyTest(unittest.TestCase):
    """What submit sends, checked against a stand-in server."""

    def test_random_keys_are_kept_only_with_the_task(self):
        import http.server
        import json

        bodies = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                bodies.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
                out = json.dumps({"id": "t", "queue": "q", "state": "queued", "attempt": 0}).encode()
                self.send_response(201)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(out)))
                self.end_headers()
                self.wfile.write(out)

            def log_message(self, *args):
                pass

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        client = Client(f"http://127.0.0.1:{server.server_address[1]}")
        self.addCleanup(client.close)

        client.submit("q")
        client.submit("q", idempotency_key="pay-1")
        client.submit("q", idempotency_key="pay-2", idempotency_ttl_ms=60_000)
        random, mine, ttl = bodies
        self.assertTrue(random["idempotency_key"])
        self.assertEqual(random["idempotency_ttl_ms"], 0)
        self.assertNotIn("idempotency_ttl_ms", mine)
        self.assertEqual(ttl["idempotency_ttl_ms"], 60_000)


class _Standby:
    """A fake orchestrator that does not lead: answers 503 not_leader to everything."""

    def __init__(self):
        import http.server

        class Handler(http.server.BaseHTTPRequestHandler):
            def _refuse(self):
                self.rfile.read(int(self.headers.get("content-length") or 0))
                body = b'{"error":{"code":"not_leader","message":"standby"}}'
                self.send_response(503)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            do_GET = do_POST = do_PUT = _refuse

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@unittest.skipUnless(os.environ.get("ORCH_URL"), "needs ORCH_URL")
class FailoverTest(unittest.TestCase):
    def test_moves_past_dead_and_standby_addresses(self):
        standby = _Standby()
        self.addCleanup(standby.close)
        real = os.environ["ORCH_URL"]
        client = Client(f"http://127.0.0.1:1,{standby.url},{real}", token=os.environ.get("API_TOKEN"))
        self.addCleanup(client.close)
        queue = f"py-{uuid.uuid4().hex[:12]}"
        client.configure_queue(queue, retry_backoff_ms=10)
        worker = Worker(client, queue)
        worker.on(queue, lambda ctx: ctx.payload * 2)
        worker.start()
        self.addCleanup(worker.stop)
        self.assertEqual(client.run(queue, 21).result, 42)
        self.assertEqual(client._current, 2, "remembers the leader")

    def test_only_standbys_is_an_error(self):
        standby = _Standby()
        self.addCleanup(standby.close)
        client = Client(f"{standby.url},http://127.0.0.1:1")
        self.addCleanup(client.close)
        with self.assertRaises(TransportError):
            client.queues()
        with self.assertRaises(ApiError) as caught:
            client.queues()  # now starting at the standby again
        self.assertEqual(caught.exception.code, "not_leader")

    def test_other_errors_are_not_retried_elsewhere(self):
        client = Client(f"{os.environ['ORCH_URL']},http://127.0.0.1:1", token=os.environ.get("API_TOKEN"))
        self.addCleanup(client.close)
        with self.assertRaises(ApiError) as caught:
            client.get(str(uuid.uuid4()))
        self.assertEqual(caught.exception.status, 404)
        self.assertEqual(client._current, 0)
