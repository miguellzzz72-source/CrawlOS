"""PydanticAI integration: expose durable CRAWLOS tools as PydanticAI tools.

Usage::

    from pydantic_ai import Agent
    from crawlos import CRAWLOS
    from crawlos.integrations.pydantic_ai import crawlos_tools

    @CRAWLOS.tool(description="Look up an order")
    async def lookup_order(order_id: str) -> dict: ...

    @CRAWLOS.workflow(budget={"max_tool_calls": 8})
    async def support_agent(order_id: str) -> str:
        agent = Agent("openai:gpt-4o-mini", tools=crawlos_tools())
        result = await agent.run(f"Refund order {order_id}")
        return str(result.output)

Every tool returned is a ``pydantic_ai.Tool`` whose body runs through its
durable ``@CRAWLOS.tool`` wrapper: inside a workflow its result is
checkpointed, replays reuse the recorded result, and the call counts against
the run's budget. PydanticAI derives the argument schema from the Python
function signature (type hints); the name and description come from
``@CRAWLOS.tool(...)``. The framework import is optional; this module raises a
clear error only when an adapter function is called without ``pydantic-ai``
installed.
"""

from __future__ import annotations

from typing import Any, Iterable, List, Optional

from .._error import CRAWLOSException

try:
    from pydantic_ai import Tool as _PydanticAITool
except ImportError:  # pragma: no cover - exercised only without the extra
    _PydanticAITool = None  # type: ignore[assignment,misc]


def _require_pydantic_ai() -> Any:
    if _PydanticAITool is None:
        raise CRAWLOSException(
            "The PydanticAI integration requires the 'pydantic-ai' package. "
            "Install it with: pip install pydantic-ai"
        )
    return _PydanticAITool


def _make_tool(info: Any) -> Any:
    Tool = _require_pydantic_ai()
    return Tool(
        info.func,
        name=info.name,
        description=info.description,
    )


def crawlos_tools(
    *,
    names: Optional[Iterable[str]] = None,
    registry: Any = None,
) -> List[Any]:
    """Return registered CRAWLOS tools as PydanticAI ``Tool`` objects.

    Args:
        names: Optional subset of tool names to include. Unknown names raise
            ``CRAWLOSException``.
        registry: Optional CRAWLOS registry; defaults to the global one.
    """
    _require_pydantic_ai()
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
    return [_make_tool(info) for info in infos]
