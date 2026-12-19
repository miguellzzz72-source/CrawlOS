"""A model-agnostic durable agent loop.

The model is a deterministic fake that returns tool calls by name; swap
`next_tool_call` for any LLM SDK call and keep the loop. Every tool call goes
through `CRAWLOS.call_tool`, so it is checkpointed exactly once per run.

Run it:
    python examples/llm_agent_loop.py
"""

import json
import os
from typing import Any, Optional

from crawlos import CRAWLOS, CRAWLOSClient

APP_NAME = "llm-agent-loop"
DB_PATH = os.path.abspath("llm_agent_loop.sqlite")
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
def lookup_order(order_id: str) -> dict[str, Any]:
    print(f"[tool] lookup_order({order_id!r})")
    return {"order_id": order_id, "amount": 149.90}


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
def issue_refund(order_id: str, amount: float) -> str:
    print(f"[tool] issue_refund({order_id!r}, {amount})")
    return f"refund-{order_id}"


def next_tool_call(step: int) -> Optional[dict[str, Any]]:
    """Stand-in for an LLM: returns the next tool call, or None when done."""
    script = [
        {"name": "lookup_order", "arguments": {"order_id": "order-42"}},
        {
            "name": "issue_refund",
            "arguments": {"order_id": "order-42", "amount": 149.9},
        },
    ]
    return script[step] if step < len(script) else None


@CRAWLOS.workflow(
    budget={"max_tool_calls": 5, "max_cost_usd": 0.10, "max_tokens": 4000}
)
def agent_loop() -> list[dict[str, Any]]:
    transcript: list[dict[str, Any]] = []
    for step in range(10):
        call = next_tool_call(step)
        if call is None:
            break
        result = CRAWLOS.call_tool(call["name"], call["arguments"])
        CRAWLOS.record_usage(tokens=120, cost_usd=0.002)
        transcript.append({"tool": call["name"], "result": result})
    return transcript


if __name__ == "__main__":
    schemas = CRAWLOS.tool_schemas("openai")
    print("tool schemas (OpenAI):", json.dumps(schemas, indent=2))
    CRAWLOS.launch()
    handle = CRAWLOS.start_workflow(agent_loop)
    print("[demo] transcript:", handle.get_result())
    client = CRAWLOSClient(system_database_url=SYSTEM_DB_URL)
    print("[demo] budget:", client.get_budget(handle.workflow_id))
    client.destroy()
    CRAWLOS.destroy()
