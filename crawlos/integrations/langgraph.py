"""LangGraph / LangChain integration: expose durable CRAWLOS tools as tools.

Usage with a LangGraph agent::

    from langchain_core.messages import HumanMessage
    from langgraph.prebuilt import create_react_agent
    from crawlos import CRAWLOS
    from crawlos.integrations.langgraph import crawlos_tools

    @CRAWLOS.tool(description="Look up an order")
    async def lookup_order(order_id: str) -> dict: ...

    @CRAWLOS.workflow(budget={"max_tool_calls": 8})
    async def support_agent(order_id: str) -> str:
        agent = create_react_agent(model, crawlos_tools())
        result = await agent.ainvoke(
            {"messages": [HumanMessage(content=f"Refund order {order_id}")]}
        )
        return str(result["messages"][-1].content)

Every tool returned is a ``langchain_core.tools.StructuredTool`` whose body
runs through its durable ``@CRAWLOS.tool`` wrapper: inside a workflow its
result is checkpointed, replays reuse the recorded result, and the call counts
against the run's budget. The framework import is optional; this module raises
a clear error only when an adapter function is called without
``langchain-core`` installed.
"""

from __future__ import annotations

import inspect
from typing import Any, Iterable, List, Optional

from .._error import CRAWLOSException

try:
    from langchain_core.tools import StructuredTool as _LangChainStructuredTool
except ImportError:  # pragma: no cover - exercised only without the extra
    _LangChainStructuredTool = None  # type: ignore[assignment,misc]


def _require_langchain() -> Any:
    if _LangChainStructuredTool is None:
        raise CRAWLOSException(
            "The LangGraph integration requires the 'langchain-core' package. "
            "Install it with: pip install langchain-core"
        )
    return _LangChainStructuredTool


def _make_tool(info: Any) -> Any:
    StructuredTool = _require_langchain()
    if inspect.iscoroutinefunction(info.func):

        async def coroutine(**kwargs: Any) -> Any:
            return await info.func(**kwargs)

        return StructuredTool(
            name=info.name,
            description=info.description,
            args_schema=info.parameters,
            coroutine=coroutine,
        )

    def func(**kwargs: Any) -> Any:
        return info.func(**kwargs)

    return StructuredTool(
        name=info.name,
        description=info.description,
        args_schema=info.parameters,
        func=func,
    )


def crawlos_tools(
    *,
    names: Optional[Iterable[str]] = None,
    registry: Any = None,
) -> List[Any]:
    """Return registered CRAWLOS tools as LangChain ``StructuredTool`` objects.

    Args:
        names: Optional subset of tool names to include. Unknown names raise
            ``CRAWLOSException``.
        registry: Optional CRAWLOS registry; defaults to the global one.
    """
    _require_langchain()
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
