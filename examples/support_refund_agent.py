"""A support refund agent that survives crashes, budgets and human approval.

Run it:
    python examples/support_refund_agent.py

Crash-recovery demo (run twice):
    CRAWLOS_DEMO_CRASH=1 python examples/support_refund_agent.py
    python examples/support_refund_agent.py
"""

import os
import time
from typing import Any

from crawlos import CRAWLOS, CRAWLOSClient, SetWorkflowID, WorkflowHandle

APP_NAME = "support-refund-agent"
DB_PATH = os.path.abspath("support_refund_agent.sqlite")
SYSTEM_DB_URL = os.environ.get("CRAWLOS_SYSTEM_DATABASE_URL") or f"sqlite:///{DB_PATH}"

CRAWLOS(config={"name": APP_NAME, "system_database_url": SYSTEM_DB_URL})


@CRAWLOS.tool()
def lookup_order(order_id: str) -> dict[str, Any]:
    print(f"[tool] looking up order {order_id}", flush=True)
    return {"order_id": order_id, "customer": "Ana", "amount": 149.90}


@CRAWLOS.tool()
def issue_refund(order_id: str, amount: float) -> str:
    print(f"[tool] issuing refund of {amount:.2f} for {order_id}", flush=True)
    return f"refund-{order_id}"


@CRAWLOS.tool()
def notify_customer(customer: str, message: str) -> None:
    print(f"[tool] notifying {customer}: {message}", flush=True)


@CRAWLOS.workflow()
def refund_agent(order_id: str) -> str:
    # Hard limits for this run: durable, replay-safe, enforced before every tool call.
    CRAWLOS.set_budget(max_tool_calls=5, max_cost_usd=0.10)

    order = lookup_order(order_id)
    CRAWLOS.record_usage(tokens=120, cost_usd=0.002)

    if os.environ.get("CRAWLOS_DEMO_CRASH") == "1":
        print(
            "[demo] crashing the process right after the first tool call...",
            flush=True,
        )
        os._exit(1)

    if order["amount"] > 100:
        approved = CRAWLOS.await_approval(
            f"refund-{order_id}", timeout_seconds=60
        )
        if not approved:
            notify_customer(order["customer"], "your refund was not approved")
            return "rejected"

    refund_id = issue_refund(order_id, order["amount"])
    CRAWLOS.record_usage(tokens=80, cost_usd=0.001)
    notify_customer(order["customer"], f"refund {refund_id} issued")
    print("[agent] budget:", CRAWLOS.get_budget())
    return refund_id


if __name__ == "__main__":
    CRAWLOS.launch()
    workflow_id = "refund-order-42"
    crash_demo = os.environ.get("CRAWLOS_DEMO_CRASH") == "1"

    if crash_demo:
        with SetWorkflowID(workflow_id):
            CRAWLOS.start_workflow(refund_agent, "order-42")
        # The workflow itself exits the process after its first tool call.
        time.sleep(2)
    else:
        # If the previous run crashed, launch() already recovered this workflow;
        # otherwise start it now. Either way we just wait for the result.
        handle: WorkflowHandle[str]
        try:
            handle = CRAWLOS.retrieve_workflow(workflow_id)
        except Exception:
            with SetWorkflowID(workflow_id):
                handle = CRAWLOS.start_workflow(refund_agent, "order-42")
        if handle.get_status().status in ("PENDING", "ENQUEUED", "DELAYED"):
            client = CRAWLOSClient(system_database_url=SYSTEM_DB_URL)
            client.approve(
                workflow_id,
                topic="refund-order-42",
                approver="demo-manager",
                note="ok",
            )
            client.destroy()
        print("[demo] result:", handle.get_result())
    CRAWLOS.destroy()
