"""A durable support agent built with the OpenAI Agents SDK.

CrawlOS exposes its durable tools to the Agents SDK as FunctionTools through
`crawlos_tools()`. Every tool call the model requests is checkpointed and
counted against the run's budget; if the process dies, the workflow resumes and
reuses completed tool results instead of calling them again.

Requirements:
    pip install openai-agents
    export OPENAI_API_KEY=...

Run it:
    python examples/openai_agents_agent.py
"""

import asyncio
import os
from typing import Any

from crawlos import CRAWLOS, CRAWLOSClient
from crawlos.integrations.openai_agents import crawlos_tools

APP_NAME = "openai-agents-demo"
DB_PATH = os.path.abspath("openai_agents_agent.sqlite")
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
    return {
        "order_id": order_id,
        "customer": "Ana",
        "amount": 149.90,
        "refundable": True,
    }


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


@CRAWLOS.workflow(budget={"max_tool_calls": 8, "max_cost_usd": 0.50})
async def support_agent(order_id: str) -> str:
    # Imported inside the workflow so a missing package surfaces as a clear
    # error at run time, not at module import time.
    from agents import Agent, Runner

    agent = Agent(
        name="Support agent",
        instructions=(
            "You are a support agent. Look up the order, and if it is eligible "
            "issue a refund for the exact order amount. Never refund twice."
        ),
        tools=crawlos_tools(),
    )
    result = await Runner.run(
        agent, f"Customer asks for a refund for order {order_id}."
    )
    return str(result.final_output)


async def _run() -> None:
    handle = await CRAWLOS.start_workflow_async(support_agent, "order-42")
    print("[demo] result:", await handle.get_result())
    client = CRAWLOSClient(system_database_url=SYSTEM_DB_URL)
    print("[demo] budget:", client.get_budget(handle.workflow_id))
    client.destroy()


if __name__ == "__main__":
    if not os.environ.get("OPENAI_API_KEY"):
        raise SystemExit(
            "Set OPENAI_API_KEY to run this example (and pip install openai-agents)."
        )
    try:
        import agents  # noqa: F401
    except ImportError:
        raise SystemExit("Install the OpenAI Agents SDK: pip install openai-agents")
    CRAWLOS.launch()
    asyncio.run(_run())
    CRAWLOS.destroy()
