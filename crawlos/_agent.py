"""Agent-native primitives: durable tool calls, budget guards and human approvals.

These build on the core workflow/step/durable-object machinery so that an agent
run can crash at any point and resume without repeating side effects, overspend
or lose a pending human decision.
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import functools
import inspect
import math
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, Iterator, List, NoReturn, Optional

from ._durable_object import DurableObjectState
from ._error import (
    CRAWLOSApprovalTimeoutError,
    CRAWLOSBudgetExceededError,
    CRAWLOSException,
    CRAWLOSWorkflowCancelledError,
)

_BUDGET_OBJECT_NAME = "CRAWLOS.budget"
_APPROVAL_OBJECT_NAME = "CRAWLOS.approval"
_BUDGET_TOPIC = "__crawlos_budget__"
_DEFAULT_PAUSE_TIMEOUT_SECONDS = 7 * 24 * 60 * 60
_CLOCK_KEY = "clock_ms"

# The budget active in this execution context: (budget_id, workflow_id, limits).
# Set by set_budget()/apply_workflow_budget()/_apply_inherited_budget() in the
# workflow body, so record_usage() can skip a database round-trip when no budget
# was configured for this run. budget_id is the shared budget's object ID (the
# root workflow's ID); workflow_id tags the scope so a parent's or previous run's
# budget does not leak into another workflow that runs on the same thread/task.
_budget_scope: contextvars.ContextVar[
    Optional[tuple[str, str, dict[str, Any]]]
] = contextvars.ContextVar("crawlos_budget_scope", default=None)

_BUDGET_FIELDS = (
    "max_tokens",
    "max_cost_usd",
    "max_tool_calls",
    "max_duration_seconds",
)
_BUDGET_OPTIONS = ("on_exceed", "pause_timeout_seconds", "pause_suspend")
_BUDGET_CONFIG_FIELDS = _BUDGET_FIELDS + _BUDGET_OPTIONS
_BUDGET_POLICIES = ("fail", "pause", "cancel")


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


def _running_event_loop() -> bool:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return False
    return True


def _ensure_sync_allowed(operation: str, async_alternative: str) -> None:
    """Point sync budget APIs called on a running loop at their async twin."""
    if _running_event_loop():
        raise CRAWLOSException(
            f"CRAWLOS.{operation}() cannot run while an event loop is running (for "
            f"example inside an async workflow body). Use "
            f"`await CRAWLOS.{async_alternative}()` instead."
        )


def _set_budget_scope(budget_id: str, workflow_id: str, limits: dict[str, Any]) -> None:
    _budget_scope.set((budget_id, workflow_id, dict(limits)))
    from ._context import get_local_crawlos_context

    ctx = get_local_crawlos_context()
    if ctx is not None and ctx.workflow_id == workflow_id:
        ctx.budget_id = budget_id
        ctx.budget_limits = dict(limits)


def _active_budget_scope() -> Optional[tuple[str, dict[str, Any]]]:
    """The (budget_id, limits) active for the workflow currently executing, if any."""
    scope = _budget_scope.get()
    if scope is None:
        return None
    from ._crawlos import CRAWLOS

    workflow_id = CRAWLOS.workflow_id
    if workflow_id is None:
        return None
    budget_id, scoped_id, limits = scope
    return (budget_id, limits) if scoped_id == workflow_id else None


def _active_budget_limits() -> Optional[dict[str, Any]]:
    """The budget configured for the workflow currently executing, if any."""
    scope = _active_budget_scope()
    return scope[1] if scope is not None else None


def _current_budget_id(workflow_id: str) -> str:
    """The budget object ID this workflow participates in (its root, or itself)."""
    scope = _active_budget_scope()
    if scope is not None:
        return scope[0]
    from ._context import get_local_crawlos_context

    ctx = get_local_crawlos_context()
    if ctx is not None and ctx.budget_id:
        return ctx.budget_id
    return workflow_id


@contextlib.contextmanager
def _budget_scope_guard() -> Iterator[None]:
    """Isolate a workflow body's budget scope and restore the caller's on exit.

    A workflow invoked directly from another workflow shares its thread (sync) or
    task (async); without restoring, the child's set_budget()/decorator budget would
    replace the parent's active budget for the rest of the parent's run.
    """
    token = _budget_scope.set(None)
    try:
        yield
    finally:
        _budget_scope.reset(token)


def _now_ms() -> int:
    return int(time.time() * 1000)


def _checkpointed_now_ms(state: DurableObjectState) -> int:
    """Wall clock read through durable state, so replays see the original value.

    Inside a workflow body state writes and reads are checkpointed steps: the write
    is skipped on replay and the read returns the value recorded the first time,
    which keeps clock-dependent budget checks deterministic across replays.
    """
    state.set(_CLOCK_KEY, _now_ms())
    return int(state.get_many([_CLOCK_KEY])[_CLOCK_KEY])


async def _checkpointed_now_ms_async(state: DurableObjectState) -> int:
    """Async variant of :func:`_checkpointed_now_ms`."""
    await state.set_async(_CLOCK_KEY, _now_ms())
    stored = await state.get_many_async([_CLOCK_KEY])
    return int(stored[_CLOCK_KEY])


def _validate_budget(
    *,
    max_tokens: Optional[int],
    max_cost_usd: Optional[float],
    max_tool_calls: Optional[int],
    max_duration_seconds: Optional[float],
    on_exceed: Optional[str],
    pause_timeout_seconds: Optional[float],
    pause_suspend: Optional[bool] = None,
) -> dict[str, Any]:
    raw: Dict[str, Any] = {
        "max_tokens": max_tokens,
        "max_cost_usd": max_cost_usd,
        "max_tool_calls": max_tool_calls,
        "max_duration_seconds": max_duration_seconds,
    }
    limits: Dict[str, Any] = {
        name: value for name, value in raw.items() if value is not None
    }
    if not limits:
        raise CRAWLOSException(
            "Budget requires at least one of max_tokens, max_cost_usd, "
            "max_tool_calls or max_duration_seconds"
        )
    for name, value in limits.items():
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise CRAWLOSException(f"{name} must be a number, got {value!r}")
        if not math.isfinite(value):
            raise CRAWLOSException(f"{name} must be finite, got {value!r}")
        if value <= 0:
            raise CRAWLOSException(f"{name} must be positive, got {value!r}")
    if max_tokens is not None and not isinstance(max_tokens, int):
        raise CRAWLOSException(f"max_tokens must be an integer, got {max_tokens!r}")
    if max_tool_calls is not None and not isinstance(max_tool_calls, int):
        raise CRAWLOSException(
            f"max_tool_calls must be an integer, got {max_tool_calls!r}"
        )

    policy = on_exceed if on_exceed is not None else "fail"
    if policy not in _BUDGET_POLICIES:
        raise CRAWLOSException(
            f"on_exceed must be one of {', '.join(_BUDGET_POLICIES)}, got {policy!r}"
        )
    pause_timeout = (
        pause_timeout_seconds
        if pause_timeout_seconds is not None
        else _DEFAULT_PAUSE_TIMEOUT_SECONDS
    )
    if (
        isinstance(pause_timeout, bool)
        or not isinstance(pause_timeout, (int, float))
        or not math.isfinite(pause_timeout)
        or pause_timeout <= 0
    ):
        raise CRAWLOSException(
            "pause_timeout_seconds must be a positive finite number, "
            f"got {pause_timeout!r}"
        )

    if pause_suspend is not None and not isinstance(pause_suspend, bool):
        raise CRAWLOSException(
            f"pause_suspend must be a boolean, got {pause_suspend!r}"
        )

    limits["on_exceed"] = policy
    limits["pause_timeout_seconds"] = pause_timeout
    limits["pause_suspend"] = bool(pause_suspend)
    return limits


def validate_budget_config(budget: Any) -> Dict[str, Any]:
    """Validate a ``@CRAWLOS.workflow(budget={...})`` mapping."""
    if not isinstance(budget, dict):
        raise CRAWLOSException(f"budget must be a dict, got {budget!r}")
    unknown = set(budget) - set(_BUDGET_CONFIG_FIELDS)
    if unknown:
        raise CRAWLOSException(
            f"Unknown budget field(s): {', '.join(sorted(unknown))}. "
            f"Allowed: {', '.join(_BUDGET_CONFIG_FIELDS)}"
        )
    return _validate_budget(
        max_tokens=budget.get("max_tokens"),
        max_cost_usd=budget.get("max_cost_usd"),
        max_tool_calls=budget.get("max_tool_calls"),
        max_duration_seconds=budget.get("max_duration_seconds"),
        on_exceed=budget.get("on_exceed"),
        pause_timeout_seconds=budget.get("pause_timeout_seconds"),
        pause_suspend=budget.get("pause_suspend"),
    )


def merge_budget_limits(
    current: Optional[Dict[str, Any]],
    *,
    limits: Optional[Dict[str, Any]] = None,
    add: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Merge replacement limits and/or additive increments onto a run's budget.

    Used by ``CRAWLOSClient.extend_budget`` to build the message that resumes a
    budget-paused run with more room to spend.
    """
    merged: Dict[str, Any] = {
        key: current[key]
        for key in _BUDGET_CONFIG_FIELDS
        if current and current.get(key) is not None
    }
    if limits is not None:
        if not isinstance(limits, dict):
            raise CRAWLOSException(f"limits must be a dict, got {limits!r}")
        unknown = set(limits) - set(_BUDGET_CONFIG_FIELDS)
        if unknown:
            raise CRAWLOSException(
                f"Unknown budget field(s): {', '.join(sorted(unknown))}"
            )
        merged.update(limits)
    if add is not None:
        if not isinstance(add, dict):
            raise CRAWLOSException(f"add must be a dict, got {add!r}")
        for name, value in add.items():
            if name not in _BUDGET_FIELDS:
                raise CRAWLOSException(
                    f"add only accepts {', '.join(_BUDGET_FIELDS)}; got {name!r}"
                )
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
                or value <= 0
            ):
                raise CRAWLOSException(
                    f"add[{name!r}] must be a positive number, got {value!r}"
                )
            merged[name] = (merged.get(name) or 0) + value
    return validate_budget_config(merged)


def set_budget(
    *,
    max_tokens: Optional[int] = None,
    max_cost_usd: Optional[float] = None,
    max_tool_calls: Optional[int] = None,
    max_duration_seconds: Optional[float] = None,
    on_exceed: Optional[str] = None,
    pause_timeout_seconds: Optional[float] = None,
    pause_suspend: Optional[bool] = None,
) -> None:
    """Set the durable budget for the current workflow run.

    Call this from the workflow body before doing work. Limits are stored in
    durable object state, so they survive crashes and replays; ``record_usage``
    (and every ``@CRAWLOS.tool`` call) enforces them. ``on_exceed`` selects what
    crossing a limit does: ``"fail"`` (default), ``"pause"`` or ``"cancel"``.
    With ``on_exceed="pause"``, ``pause_suspend=True`` parks the workflow in the
    database while waiting (requires suspend mode) instead of holding a thread.
    """
    limits = _validate_budget(
        max_tokens=max_tokens,
        max_cost_usd=max_cost_usd,
        max_tool_calls=max_tool_calls,
        max_duration_seconds=max_duration_seconds,
        on_exceed=on_exceed,
        pause_timeout_seconds=pause_timeout_seconds,
        pause_suspend=pause_suspend,
    )
    workflow_id = _current_workflow_id("set_budget")
    _ensure_sync_allowed("set_budget", "set_budget_async")
    state = DurableObjectState(_BUDGET_OBJECT_NAME, workflow_id)
    state.set("limits", limits)
    state.set("limits_source", "runtime")
    # Keep the original start time if the budget was already started (e.g. by the
    # workflow decorator or an earlier set_budget call).
    if state.get_many(["started_at_epoch_ms"]).get("started_at_epoch_ms") is None:
        state.set("started_at_epoch_ms", _now_ms())
    _set_budget_scope(workflow_id, workflow_id, limits)


async def set_budget_async(
    *,
    max_tokens: Optional[int] = None,
    max_cost_usd: Optional[float] = None,
    max_tool_calls: Optional[int] = None,
    max_duration_seconds: Optional[float] = None,
    on_exceed: Optional[str] = None,
    pause_timeout_seconds: Optional[float] = None,
    pause_suspend: Optional[bool] = None,
) -> None:
    """Async version of :func:`set_budget`, for async workflow bodies."""
    limits = _validate_budget(
        max_tokens=max_tokens,
        max_cost_usd=max_cost_usd,
        max_tool_calls=max_tool_calls,
        max_duration_seconds=max_duration_seconds,
        on_exceed=on_exceed,
        pause_timeout_seconds=pause_timeout_seconds,
        pause_suspend=pause_suspend,
    )
    workflow_id = _current_workflow_id("set_budget")
    state = DurableObjectState(_BUDGET_OBJECT_NAME, workflow_id)
    await state.set_async("limits", limits)
    await state.set_async("limits_source", "runtime")
    stored = await state.get_many_async(["started_at_epoch_ms"])
    if stored.get("started_at_epoch_ms") is None:
        await state.set_async("started_at_epoch_ms", _now_ms())
    _set_budget_scope(workflow_id, workflow_id, limits)


def apply_workflow_budget(budget: Dict[str, Any]) -> None:
    """Apply a workflow-level default budget declared on the decorator."""
    limits = validate_budget_config(budget)
    workflow_id = _current_workflow_id("budget")
    state = DurableObjectState(_BUDGET_OBJECT_NAME, workflow_id)
    state.set("limits", limits)
    state.set("limits_source", "decorator")
    state.set("started_at_epoch_ms", _now_ms())
    _set_budget_scope(workflow_id, workflow_id, limits)


async def apply_workflow_budget_async(budget: Dict[str, Any]) -> None:
    """Async version of :func:`apply_workflow_budget`."""
    limits = validate_budget_config(budget)
    workflow_id = _current_workflow_id("budget")
    state = DurableObjectState(_BUDGET_OBJECT_NAME, workflow_id)
    await state.set_async("limits", limits)
    await state.set_async("limits_source", "decorator")
    await state.set_async("started_at_epoch_ms", _now_ms())
    _set_budget_scope(workflow_id, workflow_id, limits)


def wrap_workflow_body_with_budget(
    func: Callable[..., Any], budget: Dict[str, Any]
) -> Callable[..., Any]:
    """Wrap a workflow body so its decorator budget is applied before it runs.

    The wrap happens at decoration time, so the budget lands inside the workflow
    context on every execution path (sync or async, started or invoked directly)
    and inside the background event loop for async bodies, where contextvars set
    on the caller's thread would not reach the body.
    """
    limits = validate_budget_config(budget)
    if inspect.iscoroutinefunction(func):

        @functools.wraps(func)
        async def run_async(*args: Any, **kwargs: Any) -> Any:
            with _budget_scope_guard():
                await apply_workflow_budget_async(limits)
                return await func(*args, **kwargs)

        return run_async

    @functools.wraps(func)
    def run(*args: Any, **kwargs: Any) -> Any:
        with _budget_scope_guard():
            apply_workflow_budget(limits)
            return func(*args, **kwargs)

    return run


def wrap_workflow_body_with_inherited_budget(
    func: Callable[..., Any], ctx: Any
) -> Callable[..., Any]:
    """Wrap a child workflow body so its parent's shared budget is active when it runs.

    A workflow without a budget of its own inherits its parent's shared budget:
    the body starts with the parent's budget scope active, so its tools and
    record_usage() calls count against the same durable usage counter. A child
    that declares its own budget (decorator or set_budget) switches to its own
    budget scope when that runs.
    """
    if getattr(ctx, "budget_id", None) is None:
        return func
    if inspect.iscoroutinefunction(func):

        @functools.wraps(func)
        async def run_async(*args: Any, **kwargs: Any) -> Any:
            await _apply_inherited_budget_async()
            return await func(*args, **kwargs)

        return run_async

    @functools.wraps(func)
    def run(*args: Any, **kwargs: Any) -> Any:
        _apply_inherited_budget()
        return func(*args, **kwargs)

    return run


def _inherited_budget_target() -> Optional[tuple[str, str]]:
    from ._context import get_local_crawlos_context

    ctx = get_local_crawlos_context()
    if ctx is None or not ctx.is_workflow():
        return None
    budget_id = ctx.budget_id
    if budget_id is None or budget_id == ctx.workflow_id:
        return None
    return budget_id, ctx.workflow_id


def _read_shared_budget_limits(
    budget_id: str, fallback: Optional[dict[str, Any]]
) -> Optional[dict[str, Any]]:
    from ._crawlos import _get_crawlos_instance

    stored = _get_crawlos_instance()._sys_db.get_object_state(
        _BUDGET_OBJECT_NAME, budget_id, ["limits"]
    )
    limits = stored.get("limits")
    return limits if isinstance(limits, dict) else fallback


def _apply_inherited_budget() -> None:
    target = _inherited_budget_target()
    if target is None:
        return
    from ._context import get_local_crawlos_context

    budget_id, workflow_id = target
    ctx = get_local_crawlos_context()
    fallback = ctx.budget_limits if ctx is not None else None
    limits = _read_shared_budget_limits(budget_id, fallback)
    if limits is not None:
        _set_budget_scope(budget_id, workflow_id, limits)


async def _apply_inherited_budget_async() -> None:
    target = _inherited_budget_target()
    if target is None:
        return
    from ._context import get_local_crawlos_context

    budget_id, workflow_id = target
    ctx = get_local_crawlos_context()
    fallback = ctx.budget_limits if ctx is not None else None
    limits = await asyncio.to_thread(
        _read_shared_budget_limits, budget_id, fallback
    )
    if limits is not None:
        _set_budget_scope(budget_id, workflow_id, limits)


def _first_exceeded(
    limits: dict[str, Any],
    usage: dict[str, Any],
    *,
    started_at_epoch_ms: Optional[int] = None,
    now_epoch_ms: Optional[int] = None,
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
    max_duration = limits.get("max_duration_seconds")
    if (
        max_duration is not None
        and started_at_epoch_ms is not None
        and now_epoch_ms is not None
    ):
        elapsed_ms = max(0, now_epoch_ms - started_at_epoch_ms)
        if elapsed_ms > max_duration * 1000:
            return {
                "limit_name": "max_duration_seconds",
                "usage_key": "duration_seconds",
                "limit": max_duration,
                "value": elapsed_ms / 1000.0,
            }
    return None


def _exceeded_record(
    limits: dict[str, Any],
    usage: dict[str, Any],
    started_at_epoch_ms: Optional[int],
    *,
    now_ms: Optional[int] = None,
) -> Optional[dict[str, Any]]:
    """Return a fresh exceedance record, or None if the run is within budget."""
    exceeded = _first_exceeded(
        limits,
        usage,
        started_at_epoch_ms=started_at_epoch_ms,
        now_epoch_ms=_now_ms() if now_ms is None else now_ms,
    )
    if exceeded is None:
        return None
    exceeded["policy"] = limits.get("on_exceed", "fail")
    exceeded["at_epoch_ms"] = _now_ms()
    return exceeded


def _budget_error(
    workflow_id: str,
    exceeded: dict[str, Any],
    usage: dict[str, Any],
    limits: dict[str, Any],
    policy: str,
) -> CRAWLOSBudgetExceededError:
    return CRAWLOSBudgetExceededError(
        workflow_id=workflow_id,
        limit_name=exceeded["limit_name"],
        limit=exceeded["limit"],
        usage=usage,
        limits=limits,
        policy=policy,
    )


def _in_workflow_body() -> bool:
    from ._context import get_local_crawlos_context

    ctx = get_local_crawlos_context()
    return ctx is not None and ctx.is_workflow()


def _usage_delta(tokens: Any, cost_usd: Any, tool_calls: Any) -> None:
    for name, value in (
        ("tokens", tokens),
        ("cost_usd", cost_usd),
        ("tool_calls", tool_calls),
    ):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise CRAWLOSException(f"Usage {name} must be a number, got {value!r}")
        if not math.isfinite(value) or value < 0:
            raise CRAWLOSException(f"Usage {name} must be non-negative, got {value!r}")


def _resume_limits(message: Any) -> Optional[dict[str, Any]]:
    """Validate a resume message's limits; return None when the message is not one."""
    if not isinstance(message, dict) or message.get("action") != "resume_budget":
        return None
    try:
        return validate_budget_config(message.get("limits"))
    except CRAWLOSException:
        return None


def _budget_cancel_message(
    workflow_id: str, exceeded: dict[str, Any], usage: dict[str, Any]
) -> str:
    return (
        f"Workflow {workflow_id} cancelled: budget limit {exceeded['limit_name']} "
        f"of {exceeded['limit']} exceeded (usage: {usage})"
    )


def _budget_cancel_ids(workflow_id: str, budget_id: Optional[str]) -> list[str]:
    if budget_id is None or budget_id == workflow_id:
        return [workflow_id]
    return [workflow_id, budget_id]


def _cancel_workflow_for_budget(
    workflow_id: str,
    exceeded: dict[str, Any],
    usage: dict[str, Any],
    *,
    budget_id: Optional[str] = None,
) -> NoReturn:
    """Mark the run CANCELLED in the system database, then surface the cancellation."""
    from ._crawlos import _get_crawlos_instance

    _get_crawlos_instance()._sys_db.cancel_workflows(
        _budget_cancel_ids(workflow_id, budget_id)
    )
    raise CRAWLOSWorkflowCancelledError(
        _budget_cancel_message(workflow_id, exceeded, usage)
    )


async def _cancel_workflow_for_budget_async(
    workflow_id: str,
    exceeded: dict[str, Any],
    usage: dict[str, Any],
    *,
    budget_id: Optional[str] = None,
) -> NoReturn:
    from ._crawlos import _get_crawlos_instance

    await asyncio.to_thread(
        _get_crawlos_instance()._sys_db.cancel_workflows,
        _budget_cancel_ids(workflow_id, budget_id),
    )
    raise CRAWLOSWorkflowCancelledError(
        _budget_cancel_message(workflow_id, exceeded, usage)
    )


def _record_budget_usage_in_thread(
    ctx: Any,
    budget_id: str,
    delta: dict[str, Any],
    now_ms: int,
) -> dict[str, Any]:
    from ._context import EnterCRAWLOSStepCtx
    from ._crawlos import _get_crawlos_instance

    sys_db = _get_crawlos_instance()._sys_db
    if ctx is not None and ctx.is_workflow():
        function_name = "CRAWLOS.budget.recordUsage"
        with EnterCRAWLOSStepCtx({"name": function_name}, ctx) as step_ctx:
            return sys_db.record_budget_usage_from_workflow(
                step_ctx.workflow_id,
                step_ctx.curr_step_function_id,
                function_name,
                _BUDGET_OBJECT_NAME,
                budget_id,
                delta,
                now_ms=now_ms,
            )
    return sys_db.record_budget_usage(
        _BUDGET_OBJECT_NAME, budget_id, delta, now_ms=now_ms
    )


def _record_budget_usage_sync(
    budget_id: str, delta: dict[str, Any], now_ms: int
) -> dict[str, Any]:
    from ._context import snapshot_step_context

    return _record_budget_usage_in_thread(
        snapshot_step_context(), budget_id, delta, now_ms
    )


async def _record_budget_usage_async_step(
    budget_id: str, delta: dict[str, Any], now_ms: int
) -> dict[str, Any]:
    from ._context import snapshot_step_context
    from ._crawlos import CRAWLOS

    ctx = snapshot_step_context()
    await CRAWLOS._configure_asyncio_thread_pool()
    return await asyncio.to_thread(
        _record_budget_usage_in_thread, ctx, budget_id, delta, now_ms
    )


def record_usage(
    *,
    tokens: int = 0,
    cost_usd: float = 0.0,
    tool_calls: int = 0,
) -> dict[str, Any]:
    """Record usage against the current run's budget and enforce its limits.

    Returns the cumulative usage dict. On a breach the usage is persisted first,
    then ``on_exceed`` decides the outcome: ``"fail"`` raises
    ``CRAWLOSBudgetExceededError``, ``"cancel"`` cancels the workflow, and
    ``"pause"`` waits durably for ``CRAWLOSClient.extend_budget`` (in an async
    workflow body call :func:`record_usage_async`; from inside a step the run
    fails instead). Usage is charged to the run's shared budget, so child
    workflows without a budget of their own count against their parent's.
    """
    _usage_delta(tokens, cost_usd, tool_calls)
    limits = _active_budget_limits()
    if limits is None:
        return {"tokens": 0, "cost_usd": 0.0, "tool_calls": 0}
    _ensure_sync_allowed("record_usage", "record_usage_async")

    workflow_id = _current_workflow_id("record_usage")
    budget_id = _current_budget_id(workflow_id)
    delta = {"tokens": tokens, "cost_usd": cost_usd, "tool_calls": tool_calls}
    snapshot = _record_budget_usage_sync(budget_id, delta, _now_ms())
    usage = snapshot["usage"]
    effective_limits = snapshot.get("limits") or limits
    started_at_epoch_ms = snapshot.get("started_at_epoch_ms")

    exceeded = _exceeded_record(
        effective_limits,
        usage,
        started_at_epoch_ms,
        now_ms=snapshot.get("clock_ms"),
    )
    if exceeded is None:
        return usage

    policy = exceeded.get("policy", "fail")
    # Only the workflow body can wait durably; a pause request from inside a
    # step (or elsewhere) fails the run instead of pretending it paused.
    if policy == "pause" and not _in_workflow_body():
        exceeded = {**exceeded, "policy": "fail"}
        policy = "fail"
    state = DurableObjectState(_BUDGET_OBJECT_NAME, budget_id)
    state.set("exceeded", exceeded)

    if policy == "pause":
        from ._crawlos import CRAWLOS

        timeout = (
            effective_limits.get("pause_timeout_seconds")
            or _DEFAULT_PAUSE_TIMEOUT_SECONDS
        )
        pause_suspend = bool(effective_limits.get("pause_suspend", False))
        try:
            message = CRAWLOS.recv(
                _BUDGET_TOPIC, timeout_seconds=timeout, suspend=pause_suspend
            )
        except CRAWLOSException as exc:
            state.set("exceeded", {**exceeded, "policy": "fail", "error": str(exc)})
            raise
        return _resolve_budget_pause_sync(
            workflow_id=workflow_id,
            budget_id=budget_id,
            state=state,
            limits=effective_limits,
            exceeded=exceeded,
            usage=usage,
            message=message,
            started_at_epoch_ms=started_at_epoch_ms,
        )

    if policy == "cancel":
        _cancel_workflow_for_budget(workflow_id, exceeded, usage, budget_id=budget_id)
    raise _budget_error(workflow_id, exceeded, usage, effective_limits, policy)


def _resolve_budget_pause_sync(
    *,
    workflow_id: str,
    budget_id: str,
    state: DurableObjectState,
    limits: dict[str, Any],
    exceeded: dict[str, Any],
    usage: dict[str, Any],
    message: Any,
    started_at_epoch_ms: Optional[int],
) -> dict[str, Any]:
    if message is None:
        timed_out = {**exceeded, "policy": "fail", "timed_out": True}
        state.set("exceeded", timed_out)
        raise _budget_error(workflow_id, timed_out, usage, limits, "fail")

    new_limits = _resume_limits(message)
    if new_limits is None:
        bad = {**exceeded, "policy": "fail", "invalid_resume_message": True}
        state.set("exceeded", bad)
        raise _budget_error(workflow_id, bad, usage, limits, "fail")

    state.set("limits", new_limits)
    state.set("limits_source", "resume")
    _set_budget_scope(budget_id, workflow_id, new_limits)
    resolved = {
        **exceeded,
        "resolved_at_epoch_ms": _now_ms(),
        "resolved_by": message.get("approver"),
        "resolution_note": message.get("note"),
    }
    state.set("exceeded", resolved)

    checked_now_ms = (
        _checkpointed_now_ms(state)
        if new_limits.get("max_duration_seconds") is not None
        else None
    )
    recheck = _first_exceeded(
        new_limits,
        usage,
        started_at_epoch_ms=started_at_epoch_ms,
        now_epoch_ms=checked_now_ms,
    )
    if recheck is not None:
        failed = {
            **recheck,
            "policy": "fail",
            "at_epoch_ms": _now_ms(),
            "resolved_at_epoch_ms": resolved["resolved_at_epoch_ms"],
            "resolved_by": resolved["resolved_by"],
            "resolution_note": resolved["resolution_note"],
        }
        state.set("exceeded", failed)
        raise _budget_error(workflow_id, failed, usage, new_limits, "fail")
    return usage


async def record_usage_async(
    *,
    tokens: int = 0,
    cost_usd: float = 0.0,
    tool_calls: int = 0,
) -> dict[str, Any]:
    """Async version of :func:`record_usage`, for async workflow bodies."""
    _usage_delta(tokens, cost_usd, tool_calls)
    limits = _active_budget_limits()
    if limits is None:
        return {"tokens": 0, "cost_usd": 0.0, "tool_calls": 0}

    workflow_id = _current_workflow_id("record_usage")
    budget_id = _current_budget_id(workflow_id)
    delta = {"tokens": tokens, "cost_usd": cost_usd, "tool_calls": tool_calls}
    snapshot = await _record_budget_usage_async_step(budget_id, delta, _now_ms())
    usage = snapshot["usage"]
    effective_limits = snapshot.get("limits") or limits
    started_at_epoch_ms = snapshot.get("started_at_epoch_ms")

    exceeded = _exceeded_record(
        effective_limits,
        usage,
        started_at_epoch_ms,
        now_ms=snapshot.get("clock_ms"),
    )
    if exceeded is None:
        return usage

    policy = exceeded.get("policy", "fail")
    # Only the workflow body can wait durably; a pause request from inside a
    # step (or elsewhere) fails the run instead of pretending it paused.
    if policy == "pause" and not _in_workflow_body():
        exceeded = {**exceeded, "policy": "fail"}
        policy = "fail"
    state = DurableObjectState(_BUDGET_OBJECT_NAME, budget_id)
    await state.set_async("exceeded", exceeded)

    if policy == "pause":
        from ._crawlos import CRAWLOS

        timeout = (
            effective_limits.get("pause_timeout_seconds")
            or _DEFAULT_PAUSE_TIMEOUT_SECONDS
        )
        pause_suspend = bool(effective_limits.get("pause_suspend", False))
        try:
            message = await CRAWLOS.recv_async(
                _BUDGET_TOPIC, timeout_seconds=timeout, suspend=pause_suspend
            )
        except CRAWLOSException as exc:
            await state.set_async(
                "exceeded", {**exceeded, "policy": "fail", "error": str(exc)}
            )
            raise
        return await _resolve_budget_pause_async(
            workflow_id=workflow_id,
            budget_id=budget_id,
            state=state,
            limits=effective_limits,
            exceeded=exceeded,
            usage=usage,
            message=message,
            started_at_epoch_ms=started_at_epoch_ms,
        )

    if policy == "cancel":
        await _cancel_workflow_for_budget_async(
            workflow_id, exceeded, usage, budget_id=budget_id
        )
    raise _budget_error(workflow_id, exceeded, usage, effective_limits, policy)


async def _resolve_budget_pause_async(
    *,
    workflow_id: str,
    budget_id: str,
    state: DurableObjectState,
    limits: dict[str, Any],
    exceeded: dict[str, Any],
    usage: dict[str, Any],
    message: Any,
    started_at_epoch_ms: Optional[int],
) -> dict[str, Any]:
    if message is None:
        timed_out = {**exceeded, "policy": "fail", "timed_out": True}
        await state.set_async("exceeded", timed_out)
        raise _budget_error(workflow_id, timed_out, usage, limits, "fail")

    new_limits = _resume_limits(message)
    if new_limits is None:
        bad = {**exceeded, "policy": "fail", "invalid_resume_message": True}
        await state.set_async("exceeded", bad)
        raise _budget_error(workflow_id, bad, usage, limits, "fail")

    await state.set_async("limits", new_limits)
    await state.set_async("limits_source", "resume")
    _set_budget_scope(budget_id, workflow_id, new_limits)
    resolved = {
        **exceeded,
        "resolved_at_epoch_ms": _now_ms(),
        "resolved_by": message.get("approver"),
        "resolution_note": message.get("note"),
    }
    await state.set_async("exceeded", resolved)

    checked_now_ms = (
        await _checkpointed_now_ms_async(state)
        if new_limits.get("max_duration_seconds") is not None
        else None
    )
    recheck = _first_exceeded(
        new_limits,
        usage,
        started_at_epoch_ms=started_at_epoch_ms,
        now_epoch_ms=checked_now_ms,
    )
    if recheck is not None:
        failed = {
            **recheck,
            "policy": "fail",
            "at_epoch_ms": _now_ms(),
            "resolved_at_epoch_ms": resolved["resolved_at_epoch_ms"],
            "resolved_by": resolved["resolved_by"],
            "resolution_note": resolved["resolution_note"],
        }
        await state.set_async("exceeded", failed)
        raise _budget_error(workflow_id, failed, usage, new_limits, "fail")
    return usage


def _llm_usage_cost(
    response: Any,
    provider: str,
    input_cost_per_1m: Optional[float],
    output_cost_per_1m: Optional[float],
) -> tuple[int, float]:
    """Extract token counts and cost from an OpenAI/Anthropic response (object or dict)."""
    if provider not in ("auto", "openai", "anthropic"):
        raise CRAWLOSException(
            f"provider must be 'auto', 'openai' or 'anthropic', got {provider!r}"
        )
    usage_obj = (
        response.get("usage")
        if isinstance(response, dict)
        else getattr(response, "usage", None)
    )
    if usage_obj is None:
        raise CRAWLOSException("LLM response has no usage information")

    def field(name: str) -> Any:
        if isinstance(usage_obj, dict):
            return usage_obj.get(name)
        return getattr(usage_obj, name, None)

    if provider == "auto":
        provider = "anthropic" if field("input_tokens") is not None else "openai"
    if provider == "anthropic":
        input_tokens, output_tokens = field("input_tokens"), field("output_tokens")
    else:
        input_tokens, output_tokens = field("prompt_tokens"), field("completion_tokens")

    if input_tokens is None and output_tokens is None:
        raise CRAWLOSException(
            f"Could not find {provider} token counts in the LLM response usage"
        )
    input_tokens = int(input_tokens or 0)
    output_tokens = int(output_tokens or 0)
    if input_tokens < 0 or output_tokens < 0:
        raise CRAWLOSException("LLM usage token counts must be non-negative")

    cost_usd = 0.0
    for label, price, count in (
        ("input_cost_per_1m", input_cost_per_1m, input_tokens),
        ("output_cost_per_1m", output_cost_per_1m, output_tokens),
    ):
        if price is None:
            continue
        if (
            isinstance(price, bool)
            or not isinstance(price, (int, float))
            or not math.isfinite(price)
            or price < 0
        ):
            raise CRAWLOSException(
                f"{label} must be a non-negative number, got {price!r}"
            )
        cost_usd += price * count / 1_000_000

    return input_tokens + output_tokens, cost_usd


def record_llm_usage(
    response: Any,
    *,
    provider: str = "auto",
    input_cost_per_1m: Optional[float] = None,
    output_cost_per_1m: Optional[float] = None,
) -> Dict[str, Any]:
    """Record token usage from an OpenAI/Anthropic response (object or dict)."""
    if _active_budget_limits() is not None:
        _ensure_sync_allowed("record_llm_usage", "record_llm_usage_async")
    tokens, cost_usd = _llm_usage_cost(
        response, provider, input_cost_per_1m, output_cost_per_1m
    )
    return record_usage(tokens=tokens, cost_usd=cost_usd)


async def record_llm_usage_async(
    response: Any,
    *,
    provider: str = "auto",
    input_cost_per_1m: Optional[float] = None,
    output_cost_per_1m: Optional[float] = None,
) -> Dict[str, Any]:
    """Async version of :func:`record_llm_usage`, for async workflow bodies."""
    tokens, cost_usd = _llm_usage_cost(
        response, provider, input_cost_per_1m, output_cost_per_1m
    )
    return await record_usage_async(tokens=tokens, cost_usd=cost_usd)


def get_budget() -> dict[str, Any]:
    """Return the current run's limits, usage and any recorded exceedance."""
    workflow_id = _current_workflow_id("get_budget")
    _ensure_sync_allowed("get_budget", "get_budget_async")
    state = DurableObjectState(
        _BUDGET_OBJECT_NAME, _current_budget_id(workflow_id)
    )
    stored = state.get_many(
        ["limits", "usage", "exceeded", "started_at_epoch_ms", "limits_source"]
    )
    return {
        "limits": stored.get("limits"),
        "usage": stored.get("usage"),
        "exceeded": stored.get("exceeded"),
        "started_at_epoch_ms": stored.get("started_at_epoch_ms"),
        "source": stored.get("limits_source"),
    }


async def get_budget_async() -> dict[str, Any]:
    """Async version of :func:`get_budget`, for async workflow bodies."""
    workflow_id = _current_workflow_id("get_budget")
    state = DurableObjectState(
        _BUDGET_OBJECT_NAME, _current_budget_id(workflow_id)
    )
    stored = await state.get_many_async(
        ["limits", "usage", "exceeded", "started_at_epoch_ms", "limits_source"]
    )
    return {
        "limits": stored.get("limits"),
        "usage": stored.get("usage"),
        "exceeded": stored.get("exceeded"),
        "started_at_epoch_ms": stored.get("started_at_epoch_ms"),
        "source": stored.get("limits_source"),
    }


def _approval_key(topic: str, attempt: int) -> str:
    return f"approval:{topic}:{attempt}"


def _next_approval_attempt(existing_keys: List[str], topic: str) -> int:
    """The next 1-based attempt number for ``topic``, counting legacy keys too."""
    legacy = f"approval:{topic}"
    prefix = f"approval:{topic}:"
    count = 0
    for key in existing_keys:
        if key == legacy:
            count += 1
        elif key.startswith(prefix) and key[len(prefix) :].isdigit():
            count += 1
    return count + 1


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
    suspend: bool = False,
) -> bool:
    """Pause the workflow until a human approves or rejects it.

    The request is recorded in durable state before waiting, so operators can
    inspect pending approvals with ``CRAWLOSClient.list_approvals(workflow_id)``.
    Messages sent with ``CRAWLOSClient.approve()`` / ``reject()`` (or any
    ``{"approved": bool}`` payload) resolve the wait. On timeout the default is
    to treat the request as denied; pass ``on_timeout="raise"`` to fail instead.
    With ``suspend=True`` the wait parks the workflow in the database instead of
    holding a thread (requires suspend mode); a ``send`` on the topic wakes it.
    """
    from ._crawlos import CRAWLOS

    if on_timeout not in ("deny", "raise"):
        raise CRAWLOSException(
            f"on_timeout must be 'deny' or 'raise', got {on_timeout!r}"
        )
    _ensure_sync_allowed("await_approval", "await_approval_async")
    workflow_id = _current_workflow_id("await_approval")
    state = DurableObjectState(_APPROVAL_OBJECT_NAME, workflow_id)
    attempt = _next_approval_attempt(state.keys(), topic)
    key = _approval_key(topic, attempt)
    request: Dict[str, Any] = {
        "topic": topic,
        "attempt": attempt,
        "status": "pending",
        "prompt": prompt,
        "details": details,
    }
    state.set(key, request)

    try:
        message = CRAWLOS.recv(topic, timeout_seconds=timeout_seconds, suspend=suspend)
    except CRAWLOSException as exc:
        state.set(key, {**request, "status": "error", "error": str(exc)})
        raise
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


async def await_approval_async(
    topic: str,
    *,
    timeout_seconds: float = 60.0,
    on_timeout: str = "deny",
    prompt: Optional[str] = None,
    details: Optional[Dict[str, Any]] = None,
    suspend: bool = False,
) -> bool:
    """Async version of :func:`await_approval`, for async workflow bodies."""
    from ._crawlos import CRAWLOS

    if on_timeout not in ("deny", "raise"):
        raise CRAWLOSException(
            f"on_timeout must be 'deny' or 'raise', got {on_timeout!r}"
        )
    workflow_id = _current_workflow_id("await_approval")
    state = DurableObjectState(_APPROVAL_OBJECT_NAME, workflow_id)
    attempt = _next_approval_attempt(await state.keys_async(), topic)
    key = _approval_key(topic, attempt)
    request: Dict[str, Any] = {
        "topic": topic,
        "attempt": attempt,
        "status": "pending",
        "prompt": prompt,
        "details": details,
    }
    await state.set_async(key, request)

    try:
        message = await CRAWLOS.recv_async(
            topic, timeout_seconds=timeout_seconds, suspend=suspend
        )
    except CRAWLOSException as exc:
        await state.set_async(key, {**request, "status": "error", "error": str(exc)})
        raise
    if message is None:
        if on_timeout == "raise":
            await state.set_async(key, {**request, "status": "timeout"})
            raise CRAWLOSApprovalTimeoutError(topic, timeout_seconds)
        await state.set_async(
            key, {**request, "status": "timeout", "approved": False}
        )
        return False

    approved, approver, note = _parse_approval(message)
    await state.set_async(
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


def _record_tool_call(tool_name: Optional[str] = None) -> None:
    from ._crawlos import CRAWLOS

    if CRAWLOS.workflow_id is not None and _active_budget_limits() is not None:
        if tool_name is not None and _running_event_loop():
            raise CRAWLOSException(
                f"Sync tool '{tool_name}' was called inside an async workflow body, "
                "where a durable budget cannot be charged without blocking the event "
                "loop. Define the tool as `async def` and `await` it."
            )
        record_usage(tool_calls=1)


async def _record_tool_call_async() -> None:
    from ._crawlos import CRAWLOS

    if CRAWLOS.workflow_id is not None and _active_budget_limits() is not None:
        await record_usage_async(tool_calls=1)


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
    durable_retries: bool = False,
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
        durable_retries=durable_retries,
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
                await _record_tool_call_async()
                return await step_fn(*args, **kwargs)

        else:

            @functools.wraps(fn)
            def inner(*args: Any, **kwargs: Any) -> Any:
                return fn(*args, **kwargs)

            step_fn = step_decorator(inner)

            @functools.wraps(fn)
            def wrapper(*args: Any, **kwargs: Any) -> Any:
                _record_tool_call(tool_name)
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
