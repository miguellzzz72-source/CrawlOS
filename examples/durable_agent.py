"""A durable tool-calling agent built with CRAWLOS.run_agent().

The loop, checkpointing, budget enforcement and human approval are all handled
by CrawlOS; the model is a deterministic fake that returns OpenAI-style
responses, so this runs offline with no API key. Swap ``call_model`` for a real
OpenAI/Anthropic call (or an adapter) and keep the rest.

Run it:
    python examples/durable_agent.py
"""

import json
import os
import time
from typing import Any

from crawlos import CRAWLOS, CRAWLOSClient

APP_NAME = "durable-agent"
DB_PATH = os.path.abspath("durable_agent.sqlite")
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
def issue_refund(order_id: str, amount: float) -> str:
    print(f"[tool] issue_refund({order_id!r}, {amount})", flush=True)
    return f"refund-{order_id}"


def _tool_results(messages: list[dict[str, Any]]) -> dict[str, Any]:
    results: dict[str, Any] = {}
    for message in messages:
        if message.get("role") == "tool":
            results[message["name"]] = json.loads(message["content"])
    return results


def call_model(
    messages: list[dict[str, Any]], tools: list[dict[str, Any]]
) -> dict[str, Any]:
    """Deterministic stand-in for an LLM: returns OpenAI-style responses."""
    results = _tool_results(messages)
    if "lookup_order" not in results:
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
                                    "arguments": json.dumps({"order_id": "order-42"}),
                                },
                            }
                        ],
                    }
                }
            ],
            "usage": {"prompt_tokens": 120, "completion_tokens": 24},
        }
    if "issue_refund" not in results:
        amount = results["lookup_order"]["amount"]
        return {
            "choices": [
                {
                    "message": {
                        "role": "assistant",
                        "content": None,
                        "tool_calls": [
                            {
                                "id": "call_refund",
                                "type": "function",
                                "function": {
                                    "name": "issue_refund",
                                    "arguments": json.dumps(
                                        {"order_id": "order-42", "amount": amount}
                                    ),
                                },
                            }
                        ],
                    }
                }
            ],
            "usage": {"prompt_tokens": 150, "completion_tokens": 30},
        }
    return {
        "choices": [
            {
                "message": {
                    "role": "assistant",
                    "content": "Refund issued for order-42: refund-order-42.",
                }
            }
        ],
        "usage": {"prompt_tokens": 180, "completion_tokens": 20},
    }


@CRAWLOS.workflow(
    budget={"max_tool_calls": 5, "max_tokens": 4000, "max_cost_usd": 0.10}
)
def refund_agent(order_id: str) -> Any:
    result = CRAWLOS.run_agent(
        call_model,
        f"Refund order {order_id}.",
        system_prompt="You are a support agent. Look up the order before refunding it.",
        approve_tools=["issue_refund"],
        approval_timeout_seconds=60,
        input_cost_per_1m=0.15,
        output_cost_per_1m=0.60,
        return_transcript=True,
    )
    return result, CRAWLOS.get_budget()


if __name__ == "__main__":
    CRAWLOS.launch()
    handle = CRAWLOS.start_workflow(refund_agent, "order-42")

    # The workflow pauses for human approval before issue_refund runs. In a real
    # app an operator would approve via the CLI (`crawlos workflow approvals <id>`
    # / CRAWLOSClient.approve); here we approve automatically.
    client = CRAWLOSClient(system_database_url=SYSTEM_DB_URL)
    topic = "agent.tool.issue_refund.1.0"
    for _ in range(100):
        approval = client.get_approval(handle.workflow_id, topic)
        if approval is not None and approval.get("status") == "pending":
            client.approve(handle.workflow_id, topic, approver="demo-manager")
            break
        time.sleep(0.05)

    result, budget = handle.get_result()
    print("[demo] output:", result.output)
    print("[demo] steps:", result.steps, "tool calls:", result.tool_calls)
    print("[demo] budget usage:", budget["usage"])
    client.destroy()
    CRAWLOS.destroy()
