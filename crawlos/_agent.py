"""Agent-native primitives: durable tool calls, budget guards and human approvals.

These build on the core workflow/step/durable-object machinery so that an agent
run can crash at any point and resume without repeating side effects, overspend
or lose a pending human decision.
"""

from __future__ import annotations

import contextvars
import functools
import inspect
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional

from ._durable_object import DurableObjectState
from ._error import (
    CRAWLOSApprovalTimeoutError,
    CRAWLOSBudgetExceededError,
    CRAWLOSException,
)

_BUDGET_OBJECT_NAME = "CRAWLOS.budget"
_APPROVAL_OBJECT_NAME = "CRAWLOS.approval"

# Set by set_budget() inside the workflow body, so record_usage() can skip a
# database round-trip when no budget was configured for this run.
_budget_limits: contextvars.ContextVar[Optional[dict[str, Any]]] = (
    contextvars.ContextVar("crawlos_budget_limits", default=None)
)

_BUDGET_FIELDS = ("max_tokens", "max_cost_usd", "max_tool_calls")


@dataclass(frozen=True)
class ToolInfo:
    """Metadata for a durable agent tool, usable to build LLM tool schemas."""

    name: str
    description: str
    parameters: Dict[str, Any]
    func: Callable[..., Any]


def _current_workflow_id(operation: str) -> str:
    from ._crawlos import CRAWLOS

    workflow_id = CRAWLOS.workflow_id
    if workflow_id is None:
        raise CRAWLOSException(f"{operation}() must be called from within a workflow")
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
            "Budget requires at least one of max_tokens, max_cost_usd or max_tool_calls"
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


def validate_budget_config(budget: Any) -> Dict[str, Any]:
    """Validate a ``@CRAWLOS.workflow(budget={...})`` mapping."""
    if not isinstance(budget, dict):
        raise CRAWLOSException(f"budget must be a dict, got {budget!r}")
    unknown = set(budget) - set(_BUDGET_FIELDS)
    if unknown:
        raise CRAWLOSException(
            f"Unknown budget field(s): {', '.join(sorted(unknown))}. "
            f"Allowed: {', '.join(_BUDGET_FIELDS)}"
        )
    return _validate_budget(
        max_tokens=budget.get("max_tokens"),
        max_cost_usd=budget.get("max_cost_usd"),
        max_tool_calls=budget.get("max_tool_calls"),
    )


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


def apply_workflow_budget(budget: Dict[str, Any]) -> None:
    """Apply a workflow-level default budget declared on the decorator."""
    limits = validate_budget_config(budget)
    workflow_id = _current_workflow_id("budget")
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


def _approval_key(topic: str) -> str:
    return f"approval:{topic}"


def _parse_approval(message: Any) -> tuple[bool, Optional[str], Optional[str]]:
    approver: Optional[str] = None
    note: Optional[str] = None
    if isinstance(message, bool):
        return message, approver, note
    if isinstance(message, dict):
        approver = message.get("approver")
        note = message.get("note")
        if "approved" in message:
            return bool(message["approved"]), approver, note
        decision = message.get("decision")
        if isinstance(decision, str):
            return (
                decision.strip().lower() in ("approve", "approved", "yes", "allow"),
                approver,
                note,
            )
        return bool(message), approver, note
    if isinstance(message, str):
        return (
            message.strip().lower() in ("approve", "approved", "yes", "allow"),
            approver,
            note,
        )
    return bool(message), approver, note


def await_approval(
    topic: str,
    *,
    timeout_seconds: float = 60.0,
    on_timeout: str = "deny",
    prompt: Optional[str] = None,
    details: Optional[Dict[str, Any]] = None,
) -> bool:
    """Pause the workflow until a human approves or rejects it.

    The request is recorded in durable state before waiting, so operators can
    inspect pending approvals with ``CRAWLOSClient.list_approvals(workflow_id)``.
    Messages sent with ``CRAWLOSClient.approve()`` / ``reject()`` (or any
    ``{"approved": bool}`` payload) resolve the wait. On timeout the default is
    to treat the request as denied; pass ``on_timeout="raise"`` to fail instead.
    """
    from ._crawlos import CRAWLOS

    if on_timeout not in ("deny", "raise"):
        raise CRAWLOSException(
            f"on_timeout must be 'deny' or 'raise', got {on_timeout!r}"
        )
    workflow_id = _current_workflow_id("await_approval")
    state = DurableObjectState(_APPROVAL_OBJECT_NAME, workflow_id)
    key = _approval_key(topic)
    request: Dict[str, Any] = {
        "topic": topic,
        "status": "pending",
        "prompt": prompt,
        "details": details,
    }
    state.set(key, request)

    message = CRAWLOS.recv(topic, timeout_seconds=timeout_seconds)
    if message is None:
        if on_timeout == "raise":
            state.set(key, {**request, "status": "timeout"})
            raise CRAWLOSApprovalTimeoutError(topic, timeout_seconds)
        state.set(key, {**request, "status": "timeout", "approved": False})
        return False

    approved, approver, note = _parse_approval(message)
    state.set(
        key,
        {
            **request,
            "status": "approved" if approved else "rejected",
            "approved": approved,
            "approver": approver,
            "note": note,
        },
    )
    return approved


def _record_tool_call() -> None:
    from ._crawlos import CRAWLOS

    if CRAWLOS.workflow_id is not None and _budget_limits.get() is not None:
        record_usage(tool_calls=1)


def make_tool_decorator(
    registry: Any,
    cls: Any,
    *,
    name: Optional[str] = None,
    description: Optional[str] = None,
    parameters: Optional[Dict[str, Any]] = None,
    retries_allowed: bool = False,
    interval_seconds: float = 1.0,
    max_attempts: int = 3,
    backoff_rate: float = 2.0,
    max_interval_seconds: float = 3600,
    should_retry: Optional[Callable[[BaseException], Any]] = None,
    timeout_seconds: Optional[float] = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Build the ``@CRAWLOS.tool()`` decorator.

    A tool is a durable step with agent-oriented metadata: every call is
    checkpointed exactly once per workflow run, counts against the run's
    ``max_tool_calls`` budget when one is set, and can be exported as an LLM
    tool schema via ``CRAWLOS.tool_schemas()``.
    """
    if parameters is not None and not isinstance(parameters, dict):
        raise CRAWLOSException(f"parameters must be a dict, got {parameters!r}")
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
        tool_name = name if name is not None else fn.__name__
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

        info = ToolInfo(
            name=tool_name,
            description=description or (fn.__doc__ or "").strip(),
            parameters=parameters
            or {"type": "object", "properties": {}, "additionalProperties": True},
            func=wrapper,
        )
        registry.tool_info_map[tool_name] = info
        setattr(wrapper, "_crawlos_tool", True)
        setattr(wrapper, "_crawlos_tool_name", tool_name)
        return wrapper

    return decorator


def list_tools(registry: Any) -> List[Dict[str, Any]]:
    """Return metadata for every registered tool."""
    return [
        {
            "name": info.name,
            "description": info.description,
            "parameters": info.parameters,
        }
        for info in sorted(registry.tool_info_map.values(), key=lambda i: i.name)
    ]


def tool_schemas(registry: Any, style: str = "openai") -> List[Dict[str, Any]]:
    """Export registered tools as LLM function-calling schemas."""
    if style == "openai":
        return [
            {
                "type": "function",
                "function": {
                    "name": info.name,
                    "description": info.description,
                    "parameters": info.parameters,
                },
            }
            for info in sorted(registry.tool_info_map.values(), key=lambda i: i.name)
        ]
    if style == "anthropic":
        return [
            {
                "name": info.name,
                "description": info.description,
                "input_schema": info.parameters,
            }
            for info in sorted(registry.tool_info_map.values(), key=lambda i: i.name)
        ]
    raise CRAWLOSException(
        f"Unknown tool schema style {style!r}; expected 'openai' or 'anthropic'"
    )


def call_tool(
    registry: Any, name: str, arguments: Optional[Dict[str, Any]] = None
) -> Any:
    """Dispatch a model-requested tool call by name, durably when in a workflow."""
    info = registry.tool_info_map.get(name)
    if info is None:
        known = ", ".join(sorted(registry.tool_info_map)) or "(none)"
        raise CRAWLOSException(f"Unknown tool {name!r}. Registered tools: {known}")
    return info.func(**(arguments or {}))


async def call_tool_async(
    registry: Any, name: str, arguments: Optional[Dict[str, Any]] = None
) -> Any:
    """Async variant of :func:`call_tool`."""
    info = registry.tool_info_map.get(name)
    if info is None:
        known = ", ".join(sorted(registry.tool_info_map)) or "(none)"
        raise CRAWLOSException(f"Unknown tool {name!r}. Registered tools: {known}")
    result = info.func(**(arguments or {}))
    if inspect.isawaitable(result):
        return await result
    return result
