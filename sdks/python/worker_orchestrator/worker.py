from __future__ import annotations

import asyncio
import heapq
import inspect
import itertools
import json
import logging
import os
import signal
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

from .client import ApiError, Client, OrchestratorError

log = logging.getLogger("worker_orchestrator")

Handler = Callable[["Context"], Any]


class FatalError(Exception):
    """Raise it from a handler when trying again is useless. Any other exception is
    retried until the attempts run out."""


class LeaseLost(Exception):
    """Another worker may run this execution now. Let it pass through the handler."""


class Sleeping(LeaseLost):
    """Raised by :meth:`Context.sleep` once the execution sleeps. Let it pass through the
    handler: the worker then drops this attempt without reporting, and the handler runs
    again when the sleep is over."""


@dataclass(frozen=True)
class FailedBlock:
    """A block that started and did not succeed. Its work may be done in part or, if only
    the answer got lost, completely."""

    name: str
    #: failed or cancelled
    state: str
    #: The block's execution, see :meth:`idempotency_key`.
    run_id: str
    #: How many times a worker took it. 0: it never ran.
    attempts: int
    error: Optional[str]
    #: Results of the sub-blocks it completed, by name.
    sub_blocks: Dict[str, Any]

    def idempotency_key(self, name: str) -> str:
        """The key its sub-block ran with, to look up or reverse what it did."""
        return f"{self.run_id}:{name}"


@dataclass(frozen=True)
class Failure:
    """Why the plan did not succeed."""

    #: The task was cancelled; otherwise a block failed.
    cancelled: bool
    error: Optional[str]
    blocks: List[FailedBlock]

    @staticmethod
    def _of(v: Dict[str, Any]) -> Failure:
        blocks = [
            FailedBlock(
                name=b["name"],
                state=b["state"],
                run_id=b["run_id"],
                attempts=b["attempts"],
                error=b.get("error"),
                sub_blocks=_outputs(b),
            )
            for b in v["blocks"]
        ]
        return Failure(v["cancelled"], v.get("error"), blocks)


def _outputs(v: Dict[str, Any]) -> Dict[str, Any]:
    return {c["name"]: c.get("output") for c in v.get("checkpoints") or []}


class Context:
    """What a handler gets for one execution."""

    def __init__(self, client: Client, leased: Dict[str, Any]):
        self._client = client
        #: Id of this execution, the same on every attempt.
        self.id: str = leased["id"]
        self.queue: str = leased["queue"]
        #: 1 for the first try.
        self.attempt: int = leased["attempt"]
        #: Name of the block, or None for a task without a plan.
        self.block: Optional[str] = leased.get("block")
        #: Id of the task this block belongs to, or of the task itself.
        self.task_id: str = leased.get("parent_id") or self.id
        #: The block's own payload, or the task's if it has no plan.
        self.payload: Any = leased.get("payload")
        #: What the task was submitted with.
        self.input: Any = leased.get("task_payload") if self.block else self.payload
        #: Results of the blocks that are already done, by name.
        self.results: Dict[str, Any] = leased.get("results") or {}
        #: In a step of ``on_failure``: what went wrong. Else None.
        self.failure: Optional[Failure] = (
            Failure._of(leased["failure"]) if leased.get("failure") else None
        )
        #: Grows with every attempt. Systems that remember the largest one they saw can
        #: refuse a worker that was given up.
        self.fencing_token: int = leased["lease_token"]
        self.traceparent: Optional[str] = leased.get("trace_context")
        self._lease = leased["lease_ms"] / 1000
        self._saved = _outputs(leased)
        self._stop = threading.Event()
        self._lost = False

    @property
    def cancelled(self) -> bool:
        """The task was cancelled or the lease was lost: a long handler should stop."""
        return self._stop.is_set()

    def wait_cancelled(self, seconds: float) -> bool:
        """Sleeps, but wakes up when the task is cancelled. Returns :attr:`cancelled`."""
        return self._stop.wait(seconds)

    def idempotency_key(self, name: str) -> str:
        """The same on every attempt. Pass it to the system you call."""
        return f"{self.id}:{name}"

    def sub_block(self, name: str, run: Callable[[str], Any]) -> Any:
        """Runs a step whose result is saved before this returns. If an earlier attempt
        finished it, its saved result is returned and ``run`` is not called.

        ``run`` gets :meth:`idempotency_key`, because it can run twice if the worker dies
        before the result is saved. The result must be JSON.
        """
        if name in self._saved:
            return self._saved[name]
        output = run(self.idempotency_key(name))
        if inspect.iscoroutine(output):
            output.close()
            raise FatalError(f"sub-block {name}: use a plain function, not a coroutine")
        try:
            json.dumps(output, allow_nan=False)
        except (TypeError, ValueError) as err:
            raise FatalError(f"sub-block {name} returned something that is not JSON: {err}") from err
        backoff = 0.1
        for last in (False, False, False, False, True):
            try:
                self._post("checkpoint", name=name, output=output)
                break
            except OrchestratorError as err:
                if isinstance(err, ApiError) and err.lease_lost:
                    self._lose()
                    raise LeaseLost() from err
                if isinstance(err, ApiError) and err.rejected:
                    raise FatalError(f"sub-block {name} was refused: {err}") from err
                if last:
                    raise
            time.sleep(backoff)
            backoff *= 2
        # As a later attempt would see it: tuples become lists, keys strings.
        self._saved[name] = json.loads(json.dumps(output))
        return self._saved[name]

    def sleep(self, name: str, seconds: Union[float, timedelta]) -> None:
        """Sleeps durably, holding no worker: the orchestrator ends this attempt and runs the
        handler again from the start once the time is up, also across restarts of the
        orchestrator or the worker. Raises :class:`Sleeping`; let it pass.

        When the handler runs again this sleep is recorded under ``name`` and returns at
        once, so put work that must not repeat before it into sub-blocks. Names are shared
        with sub-blocks. A sleep does not use up an attempt, and the execution keeps its
        concurrency key while it sleeps.
        """
        if name in self._saved:
            return
        if isinstance(seconds, timedelta):
            seconds = seconds.total_seconds()
        ms = max(1, round(seconds * 1000))
        backoff = 0.1
        for last in (False, False, False, False, True):
            try:
                self._post("sleep", name=name, duration_ms=ms)
                break
            except OrchestratorError as err:
                # Also a lost answer to an earlier try that did put it to sleep.
                if isinstance(err, ApiError) and err.lease_lost:
                    break
                if isinstance(err, ApiError) and err.rejected:
                    raise FatalError(f"sleep {name} was refused: {err}") from err
                if last:
                    raise
            time.sleep(backoff)
            backoff *= 2
        self._lose()
        raise Sleeping()

    def _lose(self) -> None:
        self._lost = True
        self._stop.set()

    def _post(self, action: str, **body: Any) -> Any:
        body["lease_token"] = self.fencing_token
        return self._client._call("POST", f"/v1/tasks/{self.id}/{action}", body, self.traceparent)


class Worker:
    """Takes tasks of one queue and runs them in threads.

    It asks only for as many tasks as it has free threads, and keeps their leases while
    they run::

        worker = Worker(client, "orders")

        @worker.on("load")
        def load(ctx):
            return {"order": ctx.input["order_id"]}

        worker.run()
    """

    def __init__(
        self,
        client: Client,
        queue: str,
        *,
        concurrency: int = 50,
        worker_id: Optional[str] = None,
        poll_wait: float = 20.0,
        drain_timeout: float = 30.0,
    ):
        self._client = client
        self.queue = queue
        self.concurrency = max(1, concurrency)
        self.worker_id = worker_id or f"{socket.gethostname()}-{os.getpid()}"
        self._poll_wait = poll_wait
        self._drain_timeout = drain_timeout
        self._handlers: Dict[str, Handler] = {}
        self._stopping = threading.Event()
        self._changed = threading.Condition()
        self._running = 0
        self._thread: Optional[threading.Thread] = None
        self._poll_conn: Any = None

    def on(self, name: str, handler: Optional[Handler] = None) -> Any:
        """Registers the handler of a block. Tasks without a plan go to the handler with
        the queue's name. Also works as a decorator. Handlers may be ``async``."""
        if handler is None:
            return lambda f: self.on(name, f)
        self._handlers[name] = handler
        return handler

    def run(self) -> None:
        """Works until SIGINT or SIGTERM, then finishes what is running."""
        stop = threading.Event()
        before = {s: signal.signal(s, lambda *_: stop.set()) for s in (signal.SIGINT, signal.SIGTERM)}
        try:
            self.start()
            while not stop.wait(0.5):
                pass
        finally:
            self.stop()
            for s, handler in before.items():
                signal.signal(s, handler)

    def start(self) -> Worker:
        """Works in the background until :meth:`stop`."""
        if self._thread:
            raise RuntimeError("the worker was already started")
        self._pool = ThreadPoolExecutor(self.concurrency, f"wo-{self.queue}")
        self._heartbeats = _Heartbeats()
        self._thread = threading.Thread(target=self._loop, name=f"wo-poll-{self.queue}", daemon=True)
        self._thread.start()
        return self

    def stop(self) -> bool:
        """Takes no more tasks and waits for the running ones, up to ``drain_timeout``.
        Returns whether all finished; the others are retried once their lease ends."""
        self._stopping.set()
        with self._changed:
            self._changed.notify_all()
        sock = getattr(self._poll_conn, "sock", None)
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)  # wakes up the waiting poll
            except OSError:
                pass
        end = time.monotonic() + self._drain_timeout
        if self._thread:
            self._thread.join(self._drain_timeout)
            with self._changed:
                while self._running and time.monotonic() < end:
                    self._changed.wait(end - time.monotonic())
            self._heartbeats.stop()
            self._pool.shutdown(wait=False)
        return self._running == 0

    def __enter__(self) -> Worker:
        return self.start()

    def __exit__(self, *_: Any) -> None:
        self.stop()

    def _loop(self) -> None:
        backoff = 0.2
        # Its own connection, so that stop() can break off the waiting request.
        self._poll_conn = self._client._connect()
        while True:
            with self._changed:
                while self._running >= self.concurrency and not self._stopping.is_set():
                    self._changed.wait()
                free = self.concurrency - self._running
            if self._stopping.is_set():
                break
            request = {
                "queue": self.queue,
                "worker_id": self.worker_id,
                "max_tasks": min(free, 64),
                "wait_ms": int(self._poll_wait * 1000),
            }
            try:
                tasks = self._client._call(
                    "POST", "/v1/workers/poll", request, conn=self._poll_conn, broken_off=self._stopping
                )["tasks"]
                backoff = 0.2
            except OrchestratorError as err:
                if self._stopping.is_set():
                    break
                log.warning("poll failed, trying again in %.1f s: %s", backoff, err)
                self._stopping.wait(backoff)
                backoff = min(backoff * 2, 10.0)
                continue
            with self._changed:
                self._running += len(tasks)
            for leased in tasks:
                self._pool.submit(self._execute, leased)
        self._poll_conn.close()

    def _execute(self, leased: Dict[str, Any]) -> None:
        try:
            ctx = Context(self._client, leased)
            beat = self._heartbeats.add(ctx)
            try:
                outcome = self._outcome(ctx)
                if outcome is not None:
                    self._report(ctx, outcome)
            finally:
                self._heartbeats.remove(beat)
        except Exception:
            log.exception("unexpected error; the task is retried once its lease ends")
        finally:
            with self._changed:
                self._running -= 1
                self._changed.notify_all()

    def _outcome(self, ctx: Context) -> Optional[Dict[str, Any]]:
        name = ctx.block or ctx.queue
        where = {"task_id": ctx.task_id, "activity": name, "attempt": ctx.attempt}
        try:
            handler = self._handlers.get(name)
            if handler is None:
                raise LookupError(f"this worker has no handler for {name!r}")
            result = handler(ctx)
            if inspect.iscoroutine(result):
                result = asyncio.run(result)
            try:
                json.dumps(result, allow_nan=False)
            except (TypeError, ValueError) as err:
                raise FatalError(f"{name} returned something that is not JSON: {err}") from err
            return {"status": "success", "result": result}
        except Sleeping:
            log.info("%s sleeps; the worker is free", name, extra=where)
            return None
        except LeaseLost:
            return None
        except Exception as err:
            fatal = isinstance(err, FatalError)
            log.warning("%s failed (attempt %d): %r", name, ctx.attempt, err, extra=where, exc_info=not fatal)
            message = str(err) if fatal else f"{type(err).__name__}: {err}"
            # The orchestrator cannot store NUL characters or lone surrogates.
            message = message.replace("\0", "\ufffd").encode(errors="replace").decode()
            return {"status": "failure", "error": message, "retryable": not fatal}

    def _report(self, ctx: Context, outcome: Dict[str, Any]) -> None:
        """Finished work must not be lost to a short outage: tries as long as the lease
        can still be held."""
        give_up = time.monotonic() + ctx._lease
        backoff, refused = 0.1, False
        while not ctx._lost:
            try:
                ctx._post("complete", outcome=outcome)
                return
            except OrchestratorError as err:
                if isinstance(err, ApiError) and err.lease_lost:
                    return
                if isinstance(err, ApiError) and err.rejected:
                    log.warning("the orchestrator refused the outcome: %s", err)
                    if refused:
                        return
                    refused = True
                    retryable = outcome.get("retryable", False)
                    outcome = {"status": "failure", "error": f"outcome refused: {err}", "retryable": retryable}
                    continue
                if time.monotonic() + backoff >= give_up:
                    log.warning("could not report; the task is retried once its lease ends: %s", err)
                    return
            time.sleep(backoff)
            backoff = min(backoff * 2, 2.0)


class _Heartbeats:
    """Extends the leases of all running executions from a few threads."""

    def __init__(self) -> None:
        self._due: List[Tuple[float, int, Context]] = []
        self._active: Dict[int, Context] = {}
        self._ids = itertools.count()
        self._changed = threading.Condition()
        self._stopped = False
        for i in range(4):
            threading.Thread(target=self._loop, name=f"wo-heartbeat-{i}", daemon=True).start()

    def add(self, ctx: Context) -> int:
        with self._changed:
            i = next(self._ids)
            self._active[i] = ctx
            heapq.heappush(self._due, (time.monotonic() + self._every(ctx), i, ctx))
            if self._due[0][1] == i:
                self._changed.notify()
            return i

    def remove(self, i: int) -> None:
        with self._changed:
            self._active.pop(i, None)
            # Entries of finished executions leave the heap when they come up; do not let
            # them pile up under fast tasks with long leases.
            if len(self._due) > 1000 and len(self._due) > 4 * len(self._active):
                self._due = [d for d in self._due if d[1] in self._active]
                heapq.heapify(self._due)

    def stop(self) -> None:
        with self._changed:
            self._stopped = True
            self._changed.notify_all()

    @staticmethod
    def _every(ctx: Context) -> float:
        # Condition.wait() cannot take more than this.
        return min(max(ctx._lease / 3, 0.1), 3600.0)

    def _loop(self) -> None:
        while True:
            with self._changed:
                while not self._stopped:
                    left = self._due[0][0] - time.monotonic() if self._due else None
                    if left is not None and left <= 0:
                        break
                    self._changed.wait(left)
                if self._stopped:
                    return
                _, i, ctx = heapq.heappop(self._due)
                if i not in self._active:
                    continue
            lost = False
            try:
                if ctx._post("heartbeat").get("cancel_requested"):
                    ctx._stop.set()
            except OrchestratorError as err:
                lost = isinstance(err, ApiError) and err.lease_lost
                log.warning("heartbeat of %s failed: %s", ctx.id, err)
            with self._changed:
                if lost:
                    if i in self._active:
                        ctx._lose()
                elif i in self._active:
                    heapq.heappush(self._due, (time.monotonic() + self._every(ctx), i, ctx))
                    self._changed.notify()
