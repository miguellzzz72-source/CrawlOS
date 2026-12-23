"""Durable LLM calls with `@CRAWLOS.llm()` and `CRAWLOS.call_llm_async()`.

Every model call runs inside a checkpointed step: the response (or streamed
chunks) is stored in the CrawlOS database and replayed without calling the
model again. With a workflow budget, token usage is extracted from the
response and charged automatically; pass per-million prices to also charge USD.

The model here is a deterministic fake that returns provider-shaped responses
(OpenAI chat completion, Google usage metadata, Anthropic-style stream), so the
example runs offline with SQLite and no API key. Replace the fake functions
with your SDK call (for example `client.chat.completions.create(...)`) and keep
the decorators.

Run it:
    python examples/durable_llm_agent.py
"""

import asyncio
import os
from typing import Any, AsyncIterator

from crawlos import CRAWLOS, CRAWLOSClient

APP_NAME = "durable-llm-demo"
DB_PATH = os.path.abspath("durable_llm_agent.sqlite")
SYSTEM_DB_URL = os.environ.get("CRAWLOS_SYSTEM_DATABASE_URL") or f"sqlite:///{DB_PATH}"

CRAWLOS(config={"name": APP_NAME, "system_database_url": SYSTEM_DB_URL})

model_calls: list[str] = []


@CRAWLOS.llm(input_cost_per_1m=0.15, output_cost_per_1m=0.60)
def plan_refund(order_id: str, amount: float) -> dict[str, Any]:
    """Stand-in for an OpenAI-style chat completion call."""
    model_calls.append(f"plan:{order_id}")
    print(f"[llm] plan_refund({order_id!r}, {amount})", flush=True)
    return {
        "content": f"Refund {amount:.2f} for {order_id}",
        "usage": {"prompt_tokens": 120, "completion_tokens": 30},
    }


@CRAWLOS.llm(provider="anthropic", input_cost_per_1m=3.0, output_cost_per_1m=15.0)
async def stream_summary(order_id: str) -> AsyncIterator[dict[str, Any]]:
    """Stand-in for an Anthropic-style streaming call."""
    model_calls.append(f"stream:{order_id}")
    print(f"[llm] stream_summary({order_id!r})", flush=True)
    yield {
        "type": "message_start",
        "message": {"usage": {"input_tokens": 80, "output_tokens": 1}},
    }
    yield {"type": "content_block_delta", "delta": {"text": "Refund "}}
    yield {"type": "content_block_delta", "delta": {"text": f"for {order_id} "}}
    yield {"type": "content_block_delta", "delta": {"text": "is approved."}}
    yield {"type": "message_delta", "usage": {"output_tokens": 18}}


async def fetch_policy(order_id: str) -> dict[str, Any]:
    """Plain async function, wrapped in a durable step by `call_llm_async`."""
    model_calls.append(f"policy:{order_id}")
    print(f"[llm] fetch_policy({order_id!r})", flush=True)
    return {
        "policy": "Refunds under $200 need no manager approval.",
        "usage_metadata": {
            "prompt_token_count": 40,
            "candidates_token_count": 12,
        },
    }


@CRAWLOS.workflow(budget={"max_tokens": 1000, "max_cost_usd": 0.05})
def triage_ticket(order_id: str, amount: float) -> dict[str, Any]:
    plan = plan_refund(order_id, amount)
    return {"reply": plan["content"], "budget": CRAWLOS.get_budget()}


@CRAWLOS.workflow(budget={"max_tokens": 2000, "max_cost_usd": 0.10})
async def refund_assistant(order_id: str, amount: float) -> dict[str, Any]:
    policy = await CRAWLOS.call_llm_async(
        fetch_policy,
        order_id,
        name="fetch_policy",
        input_cost_per_1m=1.25,
        output_cost_per_1m=10.0,
    )
    chunks = [chunk async for chunk in stream_summary(order_id)]
    summary = "".join(chunk.get("delta", {}).get("text", "") for chunk in chunks)
    return {
        "policy": policy["policy"],
        "summary": summary,
        "amount": amount,
        "budget": await CRAWLOS.get_budget_async(),
    }


async def _run() -> None:
    triage_handle = CRAWLOS.start_workflow(triage_ticket, "order-42", 149.90)
    triage = triage_handle.get_result()
    print("[demo] triage:", triage["reply"], flush=True)
    print("[demo] triage usage:", triage["budget"]["usage"], flush=True)

    handle = await CRAWLOS.start_workflow_async(refund_assistant, "order-42", 149.90)
    result = await handle.get_result()
    print("[demo] summary:", result["summary"], flush=True)
    print("[demo] assistant usage:", result["budget"]["usage"], flush=True)
    print("[demo] model calls:", model_calls, flush=True)

    client = CRAWLOSClient(system_database_url=SYSTEM_DB_URL)
    print("[demo] assistant budget:", client.get_budget(handle.workflow_id), flush=True)
    client.destroy()


if __name__ == "__main__":
    CRAWLOS.launch()
    asyncio.run(_run())
    CRAWLOS.destroy()
