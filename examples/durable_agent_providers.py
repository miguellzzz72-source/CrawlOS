"""Provider adapters (OpenAI / Anthropic) with parallel durable tool calls.

``openai_model_async`` and ``anthropic_model_async`` turn the official SDK
clients into ``model(messages, tools)`` callables for ``CRAWLOS.run_agent_async``.
The model calls stay durable steps (checkpointed and charged to the budget) and
tool calls run through ``CRAWLOS.call_tool_async``. This example passes small
in-memory fake clients so it runs offline with no API key; for a real run use::

    model = openai_model_async("gpt-4o-mini")        # needs OPENAI_API_KEY
    model = anthropic_model_async("claude-3-5-sonnet-latest")  # ANTHROPIC_API_KEY

Run it:
    python examples/durable_agent_providers.py
"""

import asyncio
import json
import os
from typing import Any

from crawlos import CRAWLOS
from crawlos.integrations.anthropic import anthropic_model_async
from crawlos.integrations.openai import openai_model_async

APP_NAME = "durable-agent-providers"
DB_PATH = os.path.abspath("durable_agent_providers.sqlite")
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
    await asyncio.sleep(0)
    print(f"[tool] lookup_order({order_id!r})", flush=True)
    return {"order_id": order_id, "customer": "Ana", "amount": 149.90}


@CRAWLOS.tool(
    description="Check whether an order can be refunded",
    parameters={
        "type": "object",
        "properties": {"order_id": {"type": "string"}},
        "required": ["order_id"],
    },
)
async def check_stock(order_id: str) -> dict[str, Any]:
    await asyncio.sleep(0)
    print(f"[tool] check_stock({order_id!r})", flush=True)
    return {"order_id": order_id, "refundable": True}


class _FakeOpenAICompletions:
    async def create(self, **kwargs: Any) -> dict[str, Any]:
        messages = kwargs["messages"]
        if not any(m.get("role") == "tool" for m in messages):
            return {
                "choices": [
                    {
                        "message": {
                            "role": "assistant",
                            "content": None,
                            "tool_calls": [
                                {
                                    "id": "call_lookup",
                                    "type": "function",
                                    "function": {
                                        "name": "lookup_order",
                                        "arguments": json.dumps(
                                            {"order_id": "order-42"}
                                        ),
                                    },
                                },
                                {
                                    "id": "call_stock",
                                    "type": "function",
                                    "function": {
                                        "name": "check_stock",
                                        "arguments": json.dumps(
                                            {"order_id": "order-42"}
                                        ),
                                    },
                                },
                            ],
                        }
                    }
                ],
                "usage": {"prompt_tokens": 80, "completion_tokens": 30},
            }
        return {
            "choices": [
                {
                    "message": {
                        "role": "assistant",
                        "content": "Order-42 is refundable.",
                    }
                }
            ],
            "usage": {"prompt_tokens": 120, "completion_tokens": 20},
        }


class _FakeOpenAIClient:
    def __init__(self) -> None:
        self.chat = type("Chat", (), {"completions": _FakeOpenAICompletions()})()


class _FakeAnthropicMessages:
    async def create(self, **kwargs: Any) -> dict[str, Any]:
        last = kwargs["messages"][-1]
        has_result = isinstance(last.get("content"), list) and any(
            block.get("type") == "tool_result" for block in last["content"]
        )
        if not has_result:
            return {
                "content": [
                    {
                        "type": "tool_use",
                        "id": "toolu_lookup",
                        "name": "lookup_order",
                        "input": {"order_id": "order-42"},
                    }
                ],
                "usage": {"input_tokens": 60, "output_tokens": 20},
            }
        return {
            "content": [{"type": "text", "text": "Order-42 belongs to Ana."}],
            "usage": {"input_tokens": 90, "output_tokens": 10},
        }


class _FakeAnthropicClient:
    def __init__(self) -> None:
        self.messages = _FakeAnthropicMessages()


@CRAWLOS.workflow(budget={"max_tool_calls": 5, "max_tokens": 4000})
async def openai_agent(order_id: str) -> Any:
    model = openai_model_async("gpt-4o-mini", client=_FakeOpenAIClient())
    result = await CRAWLOS.run_agent_async(
        model,
        f"Check whether order {order_id} can be refunded.",
        tools=["lookup_order", "check_stock"],
        parallel_tool_calls=True,
        return_transcript=True,
    )
    return result, await CRAWLOS.get_budget_async()


@CRAWLOS.workflow(budget={"max_tool_calls": 5, "max_tokens": 4000})
async def anthropic_agent(order_id: str) -> Any:
    model = anthropic_model_async(
        "claude-3-5-sonnet-latest", client=_FakeAnthropicClient()
    )
    result = await CRAWLOS.run_agent_async(
        model,
        f"Look up order {order_id}.",
        system_prompt="You are a support agent.",
        tools=["lookup_order"],
        return_transcript=True,
    )
    return result, await CRAWLOS.get_budget_async()


async def _run() -> None:
    for name, workflow in (
        ("openai", openai_agent),
        ("anthropic", anthropic_agent),
    ):
        handle = await CRAWLOS.start_workflow_async(workflow, "order-42")
        result, budget = await handle.get_result()
        print(f"[demo] {name} output:", result.output)
        print(
            f"[demo] {name} steps:",
            result.steps,
            "tool calls:",
            result.tool_calls,
        )
        print(f"[demo] {name} budget usage:", budget["usage"])


if __name__ == "__main__":
    CRAWLOS.launch()
    asyncio.run(_run())
    CRAWLOS.destroy()
