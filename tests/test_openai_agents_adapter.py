"""Tests for the OpenAI Agents SDK adapter (skipped when openai-agents is absent)."""

import asyncio
from typing import Any, List

import pytest

pytest.importorskip("agents")

from crawlos import CRAWLOS, CRAWLOSBudgetExceededError, CRAWLOSClient
from crawlos._error import CRAWLOSException
from crawlos.integrations.openai_agents import crawlos_tools
from tests.conftest import reexecute_workflow_by_id


def _order_params() -> dict[str, Any]:
    return {
        "type": "object",
        "properties": {"order_id": {"type": "string"}},
        "required": ["order_id"],
    }


def test_crawlos_tools_builds_function_tools(crawlos: CRAWLOS) -> None:
    from agents import Agent, FunctionTool

    @CRAWLOS.tool(
        name="adapter_echo",
        description="Echo text",
        parameters={
            "type": "object",
            "properties": {"text": {"type": "string"}},
            "required": ["text"],
        },
    )
    async def echo(text: str) -> str:
        return f"echo:{text}"

    tools = crawlos_tools(names=["adapter_echo"])
    assert len(tools) == 1
    tool = tools[0]
    assert isinstance(tool, FunctionTool)
    assert tool.name == "adapter_echo"
    assert tool.description == "Echo text"
    assert tool.params_json_schema["required"] == ["text"]
    assert tool.strict_json_schema is False

    agent = Agent(name="test-agent", tools=tools)
    assert [t.name for t in agent.tools] == ["adapter_echo"]

    with pytest.raises(CRAWLOSException, match="Unknown CRAWLOS tool"):
        crawlos_tools(names=["missing-tool"])


def test_adapter_rejects_invalid_arguments(crawlos: CRAWLOS) -> None:
    @CRAWLOS.tool(name="adapter_ping", description="Ping")
    async def ping() -> str:
        return "pong"

    tool = crawlos_tools(names=["adapter_ping"])[0]
    with pytest.raises(CRAWLOSException, match="Invalid JSON arguments"):
        asyncio.run(tool.on_invoke_tool(None, "{not json"))
    with pytest.raises(CRAWLOSException, match="JSON object"):
        asyncio.run(tool.on_invoke_tool(None, '["nope"]'))


@pytest.mark.asyncio
async def test_adapter_tool_call_is_durable_and_budgeted(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    calls: List[str] = []

    @CRAWLOS.tool(
        name="adapter_charge",
        description="Charge a card",
        parameters=_order_params(),
    )
    async def charge(order_id: str) -> str:
        calls.append(order_id)
        return f"charged-{order_id}"

    tool = crawlos_tools(names=["adapter_charge"])[0]

    @CRAWLOS.workflow(budget={"max_tool_calls": 1})
    async def run() -> Any:
        return await tool.on_invoke_tool(None, '{"order_id": "order-1"}')

    handle = await CRAWLOS.start_workflow_async(run)
    assert await handle.get_result() == "charged-order-1"
    assert calls == ["order-1"]
    budget = client.get_budget(handle.workflow_id)
    assert budget["usage"]["tool_calls"] == 1

    # Replaying the persisted run reuses the checkpointed tool result instead of
    # invoking the tool again.
    replayed = await asyncio.to_thread(
        lambda: reexecute_workflow_by_id(crawlos, handle.workflow_id).get_result()
    )
    assert replayed == "charged-order-1"
    assert calls == ["order-1"]


@pytest.mark.asyncio
async def test_adapter_tool_call_respects_budget(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    calls: List[str] = []

    @CRAWLOS.tool(
        name="adapter_charge_limit",
        description="Charge a card",
        parameters=_order_params(),
    )
    async def charge(order_id: str) -> str:
        calls.append(order_id)
        return f"charged-{order_id}"

    tool = crawlos_tools(names=["adapter_charge_limit"])[0]

    @CRAWLOS.workflow(budget={"max_tool_calls": 1})
    async def runaway() -> Any:
        first = await tool.on_invoke_tool(None, '{"order_id": "order-1"}')
        second = await tool.on_invoke_tool(None, '{"order_id": "order-2"}')
        return first, second

    handle = await CRAWLOS.start_workflow_async(runaway)
    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        await handle.get_result()
    assert exc_info.value.limit_name == "max_tool_calls"
    assert calls == ["order-1"]
