"""A durable agent whose graph runs on LangGraph.

CrawlOS exposes its durable tools to LangGraph/LangChain as StructuredTools
via `crawlos_tools()`. A LangGraph node can call them directly (as below) or
bind them to a chat model, e.g.:

    from langchain_core.messages import HumanMessage
    from langchain_openai import ChatOpenAI
    from langgraph.prebuilt import create_react_agent

    model = ChatOpenAI(model="gpt-4o-mini")
    agent = create_react_agent(model, crawlos_tools())
    result = await agent.ainvoke(
        {"messages": [HumanMessage(content="Refund order order-42")]}
    )

This runnable example uses a deterministic LangGraph StateGraph so it needs no
API key. Every tool call goes through its durable @CRAWLOS.tool wrapper and is
checkpointed and counted against the run's budget.

Requirements:
    pip install langchain-core langgraph

Run it:
    python examples/langgraph_agent.py
"""

import asyncio
import os
from typing import Any, TypedDict

from crawlos import CRAWLOS, CRAWLOSClient
from crawlos.integrations.langgraph import crawlos_tools

APP_NAME = "langgraph-agent"
DB_PATH = os.path.abspath("langgraph_agent.sqlite")
SYSTEM_DB_URL = os.environ.get("CRAWLOS_SYSTEM_DATABASE_URL") or f"sqlite:///{DB_PATH}"

CRAWLOS(config={"name": APP_NAME, "system_database_url": SYSTEM_DB_URL})


@CRAWLOS.tool(
    description="Look up an order by ID",
    parameters={
        "type": "object",
        "properties": {"order_id": {"type": "string"}},
        "required": ["order_id"],
    },
)
async def lookup_order(order_id: str) -> dict[str, Any]:
    print(f"[tool] lookup_order({order_id!r})", flush=True)
    return {"order_id": order_id, "customer": "Ana", "amount": 149.90}


@CRAWLOS.tool(
    description="Issue a refund for an order",
    parameters={
        "type": "object",
        "properties": {
            "order_id": {"type": "string"},
            "amount": {"type": "number"},
        },
        "required": ["order_id", "amount"],
    },
)
async def issue_refund(order_id: str, amount: float) -> str:
    print(f"[tool] issue_refund({order_id!r}, {amount})", flush=True)
    return f"refund-{order_id}"


class AgentState(TypedDict, total=False):
    order_id: str
    order: dict[str, Any]
    result: str


@CRAWLOS.workflow(budget={"max_tool_calls": 4, "max_cost_usd": 0.50})
async def support_agent(order_id: str) -> str:
    from langgraph.graph import END, START, StateGraph

    tools = {tool.name: tool for tool in crawlos_tools()}

    async def lookup_node(state: AgentState) -> AgentState:
        order = await tools["lookup_order"].ainvoke({"order_id": state["order_id"]})
        return {"order": order}

    async def refund_node(state: AgentState) -> AgentState:
        order = state["order"]
        refund_id = await tools["issue_refund"].ainvoke(
            {"order_id": order["order_id"], "amount": order["amount"]}
        )
        return {"result": refund_id}

    graph = StateGraph(AgentState)
    graph.add_node("lookup", lookup_node)
    graph.add_node("refund", refund_node)
    graph.add_edge(START, "lookup")
    graph.add_edge("lookup", "refund")
    graph.add_edge("refund", END)
    app = graph.compile()
    state_input: Any = {"order_id": order_id}
    final_state = await app.ainvoke(state_input)
    return str(final_state["result"])


async def _run() -> None:
    handle = await CRAWLOS.start_workflow_async(support_agent, "order-42")
    print("[demo] result:", await handle.get_result())
    client = CRAWLOSClient(system_database_url=SYSTEM_DB_URL)
    print("[demo] budget:", client.get_budget(handle.workflow_id))
    client.destroy()


if __name__ == "__main__":
    try:
        import langgraph  # noqa: F401
    except ImportError:
        raise SystemExit("Install LangGraph: pip install langgraph")
    CRAWLOS.launch()
    asyncio.run(_run())
    CRAWLOS.destroy()
