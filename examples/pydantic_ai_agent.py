"""A durable support agent built with PydanticAI.

CrawlOS exposes its durable tools to PydanticAI as Tool objects via
`crawlos_tools()`. By default the example uses PydanticAI's offline TestModel
(no API key): it calls the durable tools with generated arguments so you can
see the budget and checkpoints. Set PYDANTIC_AI_MODEL=openai:gpt-4o-mini (plus
OPENAI_API_KEY and `pip install "pydantic-ai[openai]"`) to use a real model.

Requirements:
    pip install pydantic-ai

Run it:
    python examples/pydantic_ai_agent.py
"""

import asyncio
import os
from typing import Any

from crawlos import CRAWLOS, CRAWLOSClient
from crawlos.integrations.pydantic_ai import crawlos_tools

APP_NAME = "pydantic-ai-demo"
DB_PATH = os.path.abspath("pydantic_ai_agent.sqlite")
SYSTEM_DB_URL = os.environ.get("CRAWLOS_SYSTEM_DATABASE_URL") or f"sqlite:///{DB_PATH}"

CRAWLOS(config={"name": APP_NAME, "system_database_url": SYSTEM_DB_URL})


@CRAWLOS.tool(description="Look up an order by ID")
async def lookup_order(order_id: str) -> dict[str, Any]:
    print(f"[tool] lookup_order({order_id!r})", flush=True)
    return {
        "order_id": order_id,
        "customer": "Ana",
        "amount": 149.90,
        "refundable": True,
    }


@CRAWLOS.tool(description="Issue a refund for an order")
async def issue_refund(order_id: str, amount: float) -> str:
    print(f"[tool] issue_refund({order_id!r}, {amount})", flush=True)
    return f"refund-{order_id}"


@CRAWLOS.workflow(budget={"max_tool_calls": 8, "max_cost_usd": 0.50})
async def support_agent(order_id: str) -> str:
    from pydantic_ai import Agent
    from pydantic_ai.models.test import TestModel

    model_name = os.environ.get("PYDANTIC_AI_MODEL")
    model: Any = model_name if model_name else TestModel()
    agent = Agent(
        model,
        instructions=(
            "You are a support agent. Look up the order, and if it is eligible "
            "issue a refund for the exact order amount. Never refund twice."
        ),
        tools=crawlos_tools(),
    )
    result = await agent.run(f"Customer asks for a refund for order {order_id}.")
    return str(result.output)


async def _run() -> None:
    handle = await CRAWLOS.start_workflow_async(support_agent, "order-42")
    print("[demo] result:", await handle.get_result())
    client = CRAWLOSClient(system_database_url=SYSTEM_DB_URL)
    print("[demo] budget:", client.get_budget(handle.workflow_id))
    client.destroy()


if __name__ == "__main__":
    try:
        import pydantic_ai  # noqa: F401
    except ImportError:
        raise SystemExit("Install PydanticAI: pip install pydantic-ai")
    CRAWLOS.launch()
    asyncio.run(_run())
    CRAWLOS.destroy()
