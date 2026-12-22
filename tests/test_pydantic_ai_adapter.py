"""Tests for the PydanticAI adapter (skipped when pydantic-ai is absent)."""

import asyncio
from typing import Any, List

import pytest

pytest.importorskip("pydantic_ai")

from crawlos import CRAWLOS, CRAWLOSClient
from crawlos._error import CRAWLOSException
from crawlos.integrations.pydantic_ai import crawlos_tools
from tests.conftest import reexecute_workflow_by_id


def test_crawlos_tools_builds_pydantic_ai_tools(crawlos: CRAWLOS) -> None:
    from pydantic_ai import Tool

    @CRAWLOS.tool(name="pai_echo", description="Echo text")
    async def echo(text: str) -> str:
        return f"echo:{text}"

    tools = crawlos_tools(names=["pai_echo"])
    assert len(tools) == 1
    tool = tools[0]
    assert isinstance(tool, Tool)
    assert tool.name == "pai_echo"
    assert tool.description == "Echo text"
    schema = tool.function_schema.json_schema
    assert schema["properties"]["text"]["type"] == "string"
    assert schema["required"] == ["text"]

    with pytest.raises(CRAWLOSException, match="Unknown CRAWLOS tool"):
        crawlos_tools(names=["missing-tool"])


@pytest.mark.asyncio
async def test_pydantic_ai_agent_calls_durable_tool(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    from pydantic_ai import Agent
    from pydantic_ai.messages import (
        ModelResponse,
        TextPart,
        ToolCallPart,
        ToolReturnPart,
    )
    from pydantic_ai.models.function import AgentInfo, FunctionModel

    calls: List[str] = []

    @CRAWLOS.tool(name="pai_charge", description="Charge a card")
    async def charge(order_id: str) -> str:
        calls.append(order_id)
        return f"charged-{order_id}"

    def model_fn(messages: Any, info: AgentInfo) -> ModelResponse:
        returns = [
            part
            for message in messages
            for part in getattr(message, "parts", [])
            if isinstance(part, ToolReturnPart)
        ]
        if not returns:
            return ModelResponse(
                parts=[ToolCallPart("pai_charge", {"order_id": "order-1"})]
            )
        return ModelResponse(parts=[TextPart(str(returns[-1].content))])

    tools = crawlos_tools(names=["pai_charge"])

    @CRAWLOS.workflow(budget={"max_tool_calls": 1})
    async def run() -> Any:
        agent = Agent(FunctionModel(model_fn), tools=tools)
        result = await agent.run("charge order-1")
        return str(result.output)

    handle = await CRAWLOS.start_workflow_async(run)
    assert await handle.get_result() == "charged-order-1"
    assert calls == ["order-1"]
    assert client.get_budget(handle.workflow_id)["usage"]["tool_calls"] == 1

    replayed = await asyncio.to_thread(
        lambda: reexecute_workflow_by_id(crawlos, handle.workflow_id).get_result()
    )
    assert replayed == "charged-order-1"
    assert calls == ["order-1"]


@pytest.mark.asyncio
async def test_pydantic_ai_sync_tool_in_async_workflow(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    from pydantic_ai import Agent
    from pydantic_ai.messages import (
        ModelResponse,
        TextPart,
        ToolCallPart,
        ToolReturnPart,
    )
    from pydantic_ai.models.function import AgentInfo, FunctionModel

    calls: List[str] = []

    @CRAWLOS.tool(name="pai_sync_charge", description="Charge a card")
    def charge(order_id: str) -> str:
        calls.append(order_id)
        return f"charged-{order_id}"

    def model_fn(messages: Any, info: AgentInfo) -> ModelResponse:
        returns = [
            part
            for message in messages
            for part in getattr(message, "parts", [])
            if isinstance(part, ToolReturnPart)
        ]
        if not returns:
            return ModelResponse(
                parts=[ToolCallPart("pai_sync_charge", {"order_id": "order-1"})]
            )
        return ModelResponse(parts=[TextPart(str(returns[-1].content))])

    tools = crawlos_tools(names=["pai_sync_charge"])

    @CRAWLOS.workflow(budget={"max_tool_calls": 1})
    async def run() -> Any:
        agent = Agent(FunctionModel(model_fn), tools=tools)
        result = await agent.run("charge order-1")
        return str(result.output)

    handle = await CRAWLOS.start_workflow_async(run)
    assert await handle.get_result() == "charged-order-1"
    assert calls == ["order-1"]
    assert client.get_budget(handle.workflow_id)["usage"]["tool_calls"] == 1
