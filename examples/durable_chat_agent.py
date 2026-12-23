"""Multi-turn durable chat agent: continue a conversation with ``history``.

Each chat turn runs ``CRAWLOS.run_agent_async(..., history=history,
return_transcript=True)`` inside its own durable workflow. Passing the previous
``AgentResult.messages`` back as ``history`` gives the model the whole
conversation, while every turn's model calls and tool calls stay checkpointed
steps: replaying a turn never calls the model or the tools again.

This example uses a tiny in-memory fake model, so it runs offline with no API
key. For a real provider pass ``openai_model_async("gpt-4o-mini")`` or
``anthropic_model_async("claude-3-5-sonnet-latest")`` instead of
``fake_chat_model``.

Run it:
    python examples/durable_chat_agent.py
"""

import asyncio
import json
import os
from typing import Any

from crawlos import CRAWLOS

APP_NAME = "durable-chat-agent"
DB_PATH = os.path.abspath("durable_chat_agent.sqlite")
SYSTEM_DB_URL = os.environ.get("CRAWLOS_SYSTEM_DATABASE_URL") or f"sqlite:///{DB_PATH}"

CRAWLOS(config={"name": APP_NAME, "system_database_url": SYSTEM_DB_URL})


@CRAWLOS.tool(
    description="Look up a customer's plan by name",
    parameters={
        "type": "object",
        "properties": {"customer": {"type": "string"}},
        "required": ["customer"],
    },
)
async def customer_plan(customer: str) -> dict[str, Any]:
    await asyncio.sleep(0)
    print(f"[tool] customer_plan({customer!r})", flush=True)
    return {"customer": customer, "plan": "pro", "renews_on": "2027-01-15"}


async def fake_chat_model(
    messages: list[dict[str, Any]], tools: list[dict[str, Any]]
) -> Any:
    """Scripted chat model that answers from the transcript it receives."""
    await asyncio.sleep(0)
    usage = {"prompt_tokens": 40, "completion_tokens": 10}
    last = messages[-1]
    if last["role"] == "tool":
        return {
            "final": "Ana is on the pro plan, renewing on 2027-01-15.",
            "usage": usage,
        }
    text = str(last["content"])
    lowered = text.lower()
    if "plan" in lowered and not any(m["role"] == "tool" for m in messages):
        return {
            "tool_calls": [
                {
                    "id": "call_plan",
                    "type": "function",
                    "function": {
                        "name": "customer_plan",
                        "arguments": json.dumps({"customer": "Ana"}),
                    },
                }
            ],
            "usage": usage,
        }
    if "renew" in lowered:
        return {"final": "It renews on 2027-01-15.", "usage": usage}
    if "what did i ask" in lowered:
        first_user = next(m["content"] for m in messages if m["role"] == "user")
        return {"final": f"Your first question was: {first_user!r}", "usage": usage}
    return {"final": "Could you rephrase that?", "usage": usage}


@CRAWLOS.workflow(budget={"max_tool_calls": 3, "max_tokens": 2000})
async def chat_turn(history: Any, message: str) -> Any:
    result = await CRAWLOS.run_agent_async(
        fake_chat_model,
        message,
        system_prompt="You are a concise support agent.",
        history=history,
        tools=["customer_plan"],
        return_transcript=True,
    )
    return result, await CRAWLOS.get_budget_async()


async def _run() -> None:
    history: Any = None
    for message in (
        "What is Ana's plan?",
        "When does it renew?",
        "What did I ask first?",
    ):
        handle = await CRAWLOS.start_workflow_async(chat_turn, history, message)
        result, budget = await handle.get_result()
        print(f"[user] {message}")
        print(f"[agent] {result.output}")
        print(
            f"[demo] steps={result.steps} tool_calls={result.tool_calls} "
            f"transcript={len(result.messages)} budget={budget['usage']}"
        )
        history = result.messages


if __name__ == "__main__":
    CRAWLOS.launch()
    asyncio.run(_run())
    CRAWLOS.destroy()
