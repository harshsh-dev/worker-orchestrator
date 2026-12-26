"""Builds the plan of a task from blocks. A string is short for ``block(name)``."""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Union

Step = Union[str, Dict[str, Any]]


def block(
    name: str,
    *,
    queue: Optional[str] = None,
    payload: Any = None,
    concurrency_key: Optional[str] = None,
    max_attempts: Optional[int] = None,
    priority: Optional[int] = None,
    timeout_ms: Optional[int] = None,
    max_duration_ms: Optional[int] = None,
    delay_ms: Optional[int] = None,
    retry: Optional[Dict[str, Any]] = None,
) -> Step:
    """One unit of work. What is left out is taken from the task.

    ``timeout_ms``: longest one attempt may run, even while the worker heartbeats; then it
    fails and is retried. ``max_duration_ms``: longest all attempts together may take.
    ``delay_ms``: wait this long before the block starts, holding nothing.
    ``retry``: how failed attempts are retried, see :func:`retry_policy`.
    """
    spec = {
        "name": name,
        "queue": queue,
        "payload": payload,
        "concurrency_key": concurrency_key,
        "max_attempts": max_attempts,
        "priority": priority,
        "timeout_ms": timeout_ms,
        "max_duration_ms": max_duration_ms,
        "delay_ms": delay_ms,
        "retry": retry,
    }
    return {"block": {k: v for k, v in spec.items() if v is not None}}


def retry_policy(
    *,
    initial_ms: Optional[int] = None,
    multiplier: Optional[float] = None,
    max_ms: Optional[int] = None,
    max_attempts: Optional[int] = None,
    non_retryable_errors: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """How failed attempts are retried, for ``block(retry=...)`` or ``submit(retry=...)``.

    The wait before attempt n+1 is ``initial_ms * multiplier**(n-1)``, at most ``max_ms``.
    A failure whose error starts with one of ``non_retryable_errors`` is not retried; this
    worker reports errors as ``"TypeName: message"``, so the exception's class name works.
    What is left out comes from the task, then from the queue.
    """
    policy = {
        "initial_ms": initial_ms,
        "multiplier": multiplier,
        "max_ms": max_ms,
        "max_attempts": max_attempts,
        "non_retryable_errors": None if non_retryable_errors is None else list(non_retryable_errors),
    }
    return {k: v for k, v in policy.items() if v is not None}


def sequence(*steps: Step) -> Step:
    """Steps that run one after another. The first failure skips the rest."""
    return {"sequence": [_step(s) for s in steps]}


def parallel(*steps: Step, need: Optional[int] = None, wait_all: bool = False) -> Step:
    """Steps that run at the same time.

    All must succeed, unless ``need`` says how many are enough; the rest is then
    cancelled. A failure cancels the others, unless ``wait_all`` lets them finish first.
    """
    return {
        "parallel": {
            "steps": [_step(s) for s in steps],
            "join": "all" if need is None else {"at_least": need},
            "on_failure": "wait_all" if wait_all else "fail_fast",
        }
    }


def _step(step: Step) -> Step:
    return block(step) if isinstance(step, str) else step
