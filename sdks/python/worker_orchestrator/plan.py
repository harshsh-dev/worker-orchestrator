"""Builds the plan of a task from blocks. A string is short for ``block(name)``."""

from __future__ import annotations

from typing import Any, Dict, Optional, Union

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
) -> Step:
    """One unit of work. What is left out is taken from the task.

    ``timeout_ms``: longest one attempt may run, even while the worker heartbeats; then it
    fails and is retried. ``max_duration_ms``: longest all attempts together may take.
    ``delay_ms``: wait this long before the block starts, holding nothing.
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
    }
    return {"block": {k: v for k, v in spec.items() if v is not None}}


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
