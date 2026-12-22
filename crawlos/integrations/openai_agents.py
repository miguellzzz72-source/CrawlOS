"""OpenAI Agents SDK integration: expose durable CRAWLOS tools as FunctionTools.

Usage::

    from agents import Agent, Runner
    from crawlos import CRAWLOS
    from crawlos.integrations.openai_agents import crawlos_tools

    @CRAWLOS.tool(description="Look up an order")
    async def lookup_order(order_id: str) -> dict: ...

    @CRAWLOS.workflow(budget={"max_tool_calls": 8})
    async def support_agent(order_id: str) -> str:
        agent = Agent(name="support", tools=crawlos_tools())
        result = await Runner.run(agent, f"Look up order {order_id}")
        return str(result.final_output)

Every tool the agent calls runs through its durable ``@CRAWLOS.tool`` wrapper:
inside a workflow its result is checkpointed, replays reuse the recorded result,
and the call counts against the run's budget. The framework import is optional;
this module raises a clear error only when an adapter function is called without
``openai-agents`` installed.
"""

from __future__ import annotations

import inspect
import json
from typing import Any, Iterable, List, Optional

from .._error import CRAWLOSException

try:
    from agents import FunctionTool as _AgentsFunctionTool
except ImportError:  # pragma: no cover - exercised only without the extra
    _AgentsFunctionTool = None  # type: ignore[assignment,misc]


def _require_agents() -> Any:
    if _AgentsFunctionTool is None:
        raise CRAWLOSException(
            "The OpenAI Agents SDK integration requires the 'openai-agents' "
            "package. Install it with: pip install openai-agents"
        )
    return _AgentsFunctionTool


def _make_function_tool(info: Any) -> Any:
    FunctionToolCls = _require_agents()

    async def on_invoke_tool(ctx: Any, args_json: str) -> Any:
        try:
            arguments = json.loads(args_json) if args_json else {}
        except json.JSONDecodeError as exc:
            raise CRAWLOSException(
                f"Invalid JSON arguments for CRAWLOS tool {info.name!r}: {exc}"
            ) from exc
        if not isinstance(arguments, dict):
            raise CRAWLOSException(
                f"CRAWLOS tool {info.name!r} expects a JSON object of arguments, "
                f"got {type(arguments).__name__}"
            )
        result = info.func(**arguments)
        if inspect.isawaitable(result):
            return await result
        return result

    return FunctionToolCls(
        name=info.name,
        description=info.description,
        params_json_schema=info.parameters,
        on_invoke_tool=on_invoke_tool,
        strict_json_schema=False,
    )


def crawlos_tools(
    *,
    names: Optional[Iterable[str]] = None,
    registry: Any = None,
) -> List[Any]:
    """Return registered CRAWLOS tools as OpenAI Agents SDK ``FunctionTool`` objects.

    Args:
        names: Optional subset of tool names to include. Unknown names raise
            ``CRAWLOSException``.
        registry: Optional CRAWLOS registry; defaults to the global one.
    """
    _require_agents()
    from .._crawlos import _get_or_create_crawlos_registry

    reg = registry if registry is not None else _get_or_create_crawlos_registry()
    infos = sorted(reg.tool_info_map.values(), key=lambda info: info.name)
    if names is not None:
        wanted = set(names)
        missing = wanted - set(reg.tool_info_map)
        if missing:
            raise CRAWLOSException(
                "Unknown CRAWLOS tool(s): "
                + ", ".join(sorted(missing))
                + ". Registered tools: "
                + (", ".join(sorted(reg.tool_info_map)) or "(none)")
            )
        infos = [info for info in infos if info.name in wanted]
    return [_make_function_tool(info) for info in infos]
