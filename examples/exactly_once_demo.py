"""Exactly-once tool side effects with a real crash in the middle.

The demo runs itself in two child processes against a local SQLite database:

1. The first process starts an agent workflow. Its payment tool calls a fake
   provider that records the charge in a file ledger keyed by
   ``CRAWLOS.idempotency_key``, then the process dies with ``os._exit(1)``
   *after* the charge but *before* the tool call is checkpointed.
2. The second process recovers the workflow. The tool body runs again with the
   same idempotency key; the provider recognizes the key and returns the
   original charge instead of creating a second one.

Run it:
    python examples/exactly_once_demo.py
"""

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict

APP_NAME = "exactly-once-demo"
WORKFLOW_ID = "pay-order-42"


def _charge_provider(ledger: Path, key: str, amount: float) -> Dict[str, Any]:
    """Fake payment provider that deduplicates charges by idempotency key."""
    data = (
        json.loads(ledger.read_text())
        if ledger.exists()
        else {"attempts": 0, "charges": {}}
    )
    data["attempts"] += 1
    charge: Dict[str, Any]
    if key in data["charges"]:
        print(f"[provider] duplicate request for {key}; returning original charge")
        charge = data["charges"][key]
    else:
        charge = {"charge_id": f"ch_{len(data['charges']) + 1}", "amount": amount}
        data["charges"][key] = charge
        print(f"[provider] charged {amount:.2f} for {key} -> {charge['charge_id']}")
    ledger.write_text(json.dumps(data, indent=2, sort_keys=True))
    return charge


def run_child() -> int:
    from crawlos import CRAWLOS, SetWorkflowID, WorkflowHandle

    demo_dir = Path(os.environ["CRAWLOS_DEMO_DIR"])
    db_path = demo_dir / "crawl.sqlite"
    ledger = demo_dir / "provider_ledger.json"
    crash_after_charge = os.environ.get("CRAWLOS_DEMO_CRASH") == "1"

    CRAWLOS(
        config={
            "name": APP_NAME,
            "system_database_url": f"sqlite:///{db_path.as_posix()}",
        }
    )

    @CRAWLOS.tool()
    def charge_payment(order_id: str, amount: float) -> str:
        key = CRAWLOS.idempotency_key
        assert key, "a durable tool call always has a stable idempotency key"
        print(f"[tool] charge_payment({order_id}, {amount:.2f}) key={key}")
        charge = _charge_provider(ledger, key, amount)
        if crash_after_charge:
            print("[demo] crashing before the tool call can be checkpointed...")
            os._exit(1)
        return str(charge["charge_id"])

    @CRAWLOS.tool()
    def send_receipt(order_id: str, charge_id: str) -> str:
        print(f"[tool] receipt for {order_id}: {charge_id}")
        return f"receipt-{order_id}"

    @CRAWLOS.workflow()
    def pay_agent(order_id: str) -> str:
        CRAWLOS.set_budget(max_tool_calls=5, max_cost_usd=0.10)
        charge_id = charge_payment(order_id, 49.90)
        receipt = send_receipt(order_id, charge_id)
        return f"{charge_id}/{receipt}"

    CRAWLOS.launch()
    try:
        if crash_after_charge:
            with SetWorkflowID(WORKFLOW_ID):
                CRAWLOS.start_workflow(pay_agent, "order-42")
            return 1
        handle: WorkflowHandle[Any] = CRAWLOS.retrieve_workflow(WORKFLOW_ID)
        print(f"[demo] recovered result: {handle.get_result()}")
        return 0
    finally:
        CRAWLOS.destroy()


def main() -> None:
    if os.environ.get("CRAWLOS_DEMO_CHILD") == "1":
        sys.exit(run_child())

    with tempfile.TemporaryDirectory(prefix="crawlos-exactly-once-") as tmp:
        demo_dir = Path(tmp)
        env = os.environ.copy()
        env["CRAWLOS_DEMO_CHILD"] = "1"
        env["CRAWLOS_DEMO_DIR"] = str(demo_dir)
        env["PYTHONPATH"] = os.pathsep.join(
            p
            for p in [str(Path(__file__).resolve().parents[1]), env.get("PYTHONPATH")]
            if p
        )

        print("=== run 1: charge succeeds, process crashes before checkpoint ===")
        env["CRAWLOS_DEMO_CRASH"] = "1"
        crashed = subprocess.run([sys.executable, __file__], env=env)
        assert crashed.returncode != 0, "expected the first run to crash"

        print("=== run 2: recovery replays the tool with the same key ===")
        env["CRAWLOS_DEMO_CRASH"] = "0"
        recovered = subprocess.run([sys.executable, __file__], env=env)
        assert recovered.returncode == 0, "recovery run failed"

        ledger = json.loads((demo_dir / "provider_ledger.json").read_text())
        print("=== provider ledger ===")
        print(json.dumps(ledger, indent=2, sort_keys=True))
        assert len(ledger["charges"]) == 1, ledger
        key = next(iter(ledger["charges"]))
        assert key.startswith(f"{WORKFLOW_ID}:"), key
        print("PASS: 2 provider attempts, 1 real charge (deduplicated by key)")


if __name__ == "__main__":
    main()
