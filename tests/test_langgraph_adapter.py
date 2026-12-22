"""Tests for the LangGraph / LangChain adapter (skipped without langchain-core)."""

import asyncio
from typing import Any, List

import pytest

pytest.importorskip("langchain_core")

from crawlos import CRAWLOS, CRAWLOSBudgetExceededError, CRAWLOSClient
from crawlos._error import CRAWLOSException
from crawlos.integrations.langgraph import crawlos_tools
from tests.conftest import reexecute_workflow_by_id


def _order_params() -> dict[str, Any]:
    return {
        "type": "object",
        "properties": {"order_id": {"type": "string"}},
        "required": ["order_id"],
    }


def test_crawlos_tools_builds_langchain_tools(crawlos: CRAWLOS) -> None:
    from langchain_core.tools import StructuredTool

    @CRAWLOS.tool(
        name="lg_echo",
        description="Echo text",
        parameters={
            "type": "object",
            "properties": {"text": {"type": "string"}},
            "required": ["text"],
        },
    )
    async def echo(text: str) -> str:
        return f"echo:{text}"

    tools = crawlos_tools(names=["lg_echo"])
    assert len(tools) == 1
    tool = tools[0]
    assert isinstance(tool, StructuredTool)
    assert tool.name == "lg_echo"
    assert tool.description == "Echo text"
    assert "text" in tool.args
    assert asyncio.run(tool.ainvoke({"text": "hi"})) == "echo:hi"

    with pytest.raises(CRAWLOSException, match="Unknown CRAWLOS tool"):
        crawlos_tools(names=["missing-tool"])


def test_langchain_tool_call_is_durable_and_budgeted(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    calls: List[str] = []

    @CRAWLOS.tool(
        name="lg_charge",
        description="Charge a card",
        parameters=_order_params(),
    )
    def charge(order_id: str) -> str:
        calls.append(order_id)
        return f"charged-{order_id}"

    tool = crawlos_tools(names=["lg_charge"])[0]

    @CRAWLOS.workflow(budget={"max_tool_calls": 1})
    def run() -> Any:
        return tool.invoke({"order_id": "order-1"})

    handle = CRAWLOS.start_workflow(run)
    assert handle.get_result() == "charged-order-1"
    assert calls == ["order-1"]
    assert client.get_budget(handle.workflow_id)["usage"]["tool_calls"] == 1

    replayed = reexecute_workflow_by_id(crawlos, handle.workflow_id).get_result()
    assert replayed == "charged-order-1"
    assert calls == ["order-1"]


def test_langchain_tool_call_respects_budget(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    calls: List[str] = []

    @CRAWLOS.tool(
        name="lg_charge_limit",
        description="Charge a card",
        parameters=_order_params(),
    )
    def charge(order_id: str) -> str:
        calls.append(order_id)
        return f"charged-{order_id}"

    tool = crawlos_tools(names=["lg_charge_limit"])[0]

    @CRAWLOS.workflow(budget={"max_tool_calls": 1})
    def runaway() -> Any:
        first = tool.invoke({"order_id": "order-1"})
        second = tool.invoke({"order_id": "order-2"})
        return first, second

    handle = CRAWLOS.start_workflow(runaway)
    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        handle.get_result()
    assert exc_info.value.limit_name == "max_tool_calls"
    assert calls == ["order-1"]


@pytest.mark.asyncio
async def test_async_langchain_tool_in_async_workflow(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    calls: List[str] = []

    @CRAWLOS.tool(
        name="lg_async_charge",
        description="Charge a card",
        parameters=_order_params(),
    )
    async def charge(order_id: str) -> str:
        calls.append(order_id)
        return f"charged-{order_id}"

    tool = crawlos_tools(names=["lg_async_charge"])[0]

    @CRAWLOS.workflow(budget={"max_tool_calls": 1})
    async def run() -> Any:
        return await tool.ainvoke({"order_id": "order-1"})

    handle = await CRAWLOS.start_workflow_async(run)
    assert await handle.get_result() == "charged-order-1"
    assert calls == ["order-1"]
    assert client.get_budget(handle.workflow_id)["usage"]["tool_calls"] == 1


@pytest.mark.asyncio
async def test_sync_langchain_tool_in_async_workflow(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    calls: List[str] = []

    @CRAWLOS.tool(
        name="lg_sync_in_async",
        description="Charge a card",
        parameters=_order_params(),
    )
    def charge(order_id: str) -> str:
        calls.append(order_id)
        return f"charged-{order_id}"

    tool = crawlos_tools(names=["lg_sync_in_async"])[0]

    @CRAWLOS.workflow(budget={"max_tool_calls": 1})
    async def run() -> Any:
        return await tool.ainvoke({"order_id": "order-1"})

    handle = await CRAWLOS.start_workflow_async(run)
    assert await handle.get_result() == "charged-order-1"
    assert calls == ["order-1"]
    assert client.get_budget(handle.workflow_id)["usage"]["tool_calls"] == 1
