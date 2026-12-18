"""Agent-native primitives: durable tool calls, budget guards and human approvals.

These build on the core workflow/step/durable-object machinery so that an agent
run can crash at any point and resume without repeating side effects, overspend
or lose a pending human decision.
"""

from __future__ import annotations

import contextvars
import functools
import inspect
from typing import Any, Callable, Optional

from ._durable_object import DurableObjectState
from ._error import (
    CRAWLOSApprovalTimeoutError,
    CRAWLOSBudgetExceededError,
    CRAWLOSException,
)

_BUDGET_OBJECT_NAME = "CRAWLOS.budget"

# Set by set_budget() inside the workflow body, so record_usage() can skip a
# database round-trip when no budget was configured for this run.
_budget_limits: contextvars.ContextVar[Optional[dict[str, Any]]] = (
    contextvars.ContextVar("crawlos_budget_limits", default=None)
)

_BUDGET_FIELDS = ("max_tokens", "max_cost_usd", "max_tool_calls")


def _current_workflow_id(operation: str) -> str:
    from ._crawlos import CRAWLOS

    workflow_id = CRAWLOS.workflow_id
    if workflow_id is None:
        raise CRAWLOSException(
            f"{operation}() must be called from within a workflow"
        )
    return workflow_id


def _validate_budget(
    *,
    max_tokens: Optional[int],
    max_cost_usd: Optional[float],
    max_tool_calls: Optional[int],
) -> dict[str, Any]:
    limits = {
        "max_tokens": max_tokens,
        "max_cost_usd": max_cost_usd,
        "max_tool_calls": max_tool_calls,
    }
    if all(value is None for value in limits.values()):
        raise CRAWLOSException(
            "set_budget() requires at least one of max_tokens, max_cost_usd or max_tool_calls"
        )
    for name, value in limits.items():
        if value is None:
            continue
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise CRAWLOSException(f"{name} must be a number, got {value!r}")
        if value <= 0:
            raise CRAWLOSException(f"{name} must be positive, got {value!r}")
    if max_tokens is not None and not isinstance(max_tokens, int):
        raise CRAWLOSException(f"max_tokens must be an integer, got {max_tokens!r}")
    if max_tool_calls is not None and not isinstance(max_tool_calls, int):
        raise CRAWLOSException(
            f"max_tool_calls must be an integer, got {max_tool_calls!r}"
        )
    return limits


def set_budget(
    *,
    max_tokens: Optional[int] = None,
    max_cost_usd: Optional[float] = None,
    max_tool_calls: Optional[int] = None,
) -> None:
    """Set the durable budget for the current workflow run.

    Call this from the workflow body before doing work. Limits are stored in
    durable object state, so they survive crashes and replays; ``record_usage``
    (and every ``@CRAWLOS.tool`` call) enforces them.
    """
    limits = _validate_budget(
        max_tokens=max_tokens,
        max_cost_usd=max_cost_usd,
        max_tool_calls=max_tool_calls,
    )
    workflow_id = _current_workflow_id("set_budget")
    DurableObjectState(_BUDGET_OBJECT_NAME, workflow_id).set("limits", limits)
    _budget_limits.set(limits)


def record_usage(
    *,
    tokens: int = 0,
    cost_usd: float = 0.0,
    tool_calls: int = 0,
) -> dict[str, Any]:
    """Record usage against the current run's budget and enforce its limits.

    Returns the cumulative usage dict. Raises ``CRAWLOSBudgetExceededError``
    when a limit is crossed; the usage that crossed it is persisted first.
    """
    if tokens < 0 or cost_usd < 0 or tool_calls < 0:
        raise CRAWLOSException("Usage values must be non-negative")
    limits = _budget_limits.get()
    if limits is None:
        return {"tokens": 0, "cost_usd": 0.0, "tool_calls": 0}

    workflow_id = _current_workflow_id("record_usage")
    state = DurableObjectState(_BUDGET_OBJECT_NAME, workflow_id)
    stored = state.get_many(["usage", "exceeded"])
    usage = stored.get("usage") or {
        "tokens": 0,
        "cost_usd": 0.0,
        "tool_calls": 0,
    }
    usage = {
        "tokens": usage.get("tokens", 0) + tokens,
        "cost_usd": usage.get("cost_usd", 0.0) + cost_usd,
        "tool_calls": usage.get("tool_calls", 0) + tool_calls,
    }
    state.set("usage", usage)

    exceeded = stored.get("exceeded")
    if exceeded is None:
        exceeded = _first_exceeded(limits, usage)
        if exceeded is not None:
            state.set("exceeded", exceeded)
    if exceeded is not None:
        raise CRAWLOSBudgetExceededError(
            workflow_id=workflow_id,
            limit_name=exceeded["limit_name"],
            limit=exceeded["limit"],
            usage=usage,
            limits=limits,
        )
    return usage


def _first_exceeded(
    limits: dict[str, Any], usage: dict[str, Any]
) -> Optional[dict[str, Any]]:
    checks = (
        ("max_tokens", "tokens", usage.get("tokens", 0)),
        ("max_cost_usd", "cost_usd", usage.get("cost_usd", 0.0)),
        ("max_tool_calls", "tool_calls", usage.get("tool_calls", 0)),
    )
    for limit_name, usage_key, value in checks:
        limit = limits.get(limit_name)
        if limit is not None and value > limit:
            return {
                "limit_name": limit_name,
                "usage_key": usage_key,
                "limit": limit,
                "value": value,
            }
    return None


def get_budget() -> dict[str, Any]:
    """Return the current run's limits, usage and any recorded exceedance."""
    workflow_id = _current_workflow_id("get_budget")
    state = DurableObjectState(_BUDGET_OBJECT_NAME, workflow_id)
    stored = state.get_many(["limits", "usage", "exceeded"])
    return {
        "limits": stored.get("limits"),
        "usage": stored.get("usage"),
        "exceeded": stored.get("exceeded"),
    }


def await_approval(
    topic: str,
    *,
    timeout_seconds: float = 60.0,
    on_timeout: str = "deny",
) -> bool:
    """Pause the workflow until a human approves or rejects it.

    Messages sent with ``CRAWLOSClient.approve()`` / ``reject()`` (or any
    ``{"approved": bool}`` payload) resolve the wait. On timeout the default is
    to treat the request as denied; pass ``on_timeout="raise"`` to fail instead.
    """
    from ._crawlos import CRAWLOS

    if on_timeout not in ("deny", "raise"):
        raise CRAWLOSException(
            f"on_timeout must be 'deny' or 'raise', got {on_timeout!r}"
        )
    message = CRAWLOS.recv(topic, timeout_seconds=timeout_seconds)
    if message is None:
        if on_timeout == "raise":
            raise CRAWLOSApprovalTimeoutError(topic, timeout_seconds)
        return False
    if isinstance(message, bool):
        return message
    if isinstance(message, dict):
        if "approved" in message:
            return bool(message["approved"])
        decision = message.get("decision")
        if isinstance(decision, str):
            return decision.strip().lower() in (
                "approve",
                "approved",
                "yes",
                "allow",
            )
        return bool(message)
    if isinstance(message, str):
        return message.strip().lower() in ("approve", "approved", "yes", "allow")
    return bool(message)


def _record_tool_call() -> None:
    from ._crawlos import CRAWLOS

    if CRAWLOS.workflow_id is not None and _budget_limits.get() is not None:
        record_usage(tool_calls=1)


def make_tool_decorator(
    cls: Any,
    *,
    name: Optional[str] = None,
    retries_allowed: bool = False,
    interval_seconds: float = 1.0,
    max_attempts: int = 3,
    backoff_rate: float = 2.0,
    max_interval_seconds: float = 3600,
    should_retry: Optional[Callable[[BaseException], Any]] = None,
    timeout_seconds: Optional[float] = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Build the ``@CRAWLOS.tool()`` decorator.

    A tool is a durable step with agent-oriented defaults: every call is
    checkpointed exactly once per workflow run and counts against the run's
    ``max_tool_calls`` budget when one is set.
    """
    step_decorator = cls.step(
        name=name,
        retries_allowed=retries_allowed,
        interval_seconds=interval_seconds,
        max_attempts=max_attempts,
        backoff_rate=backoff_rate,
        max_interval_seconds=max_interval_seconds,
        should_retry=should_retry,
        timeout_seconds=timeout_seconds,
    )

    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        if inspect.iscoroutinefunction(fn):

            @functools.wraps(fn)
            async def inner(*args: Any, **kwargs: Any) -> Any:
                return await fn(*args, **kwargs)

            step_fn = step_decorator(inner)

            @functools.wraps(fn)
            async def wrapper(*args: Any, **kwargs: Any) -> Any:
                _record_tool_call()
                return await step_fn(*args, **kwargs)

        else:

            @functools.wraps(fn)
            def inner(*args: Any, **kwargs: Any) -> Any:
                return fn(*args, **kwargs)

            step_fn = step_decorator(inner)

            @functools.wraps(fn)
            def wrapper(*args: Any, **kwargs: Any) -> Any:
                _record_tool_call()
                return step_fn(*args, **kwargs)

        setattr(wrapper, "_crawlos_tool", True)
        return wrapper

    return decorator
