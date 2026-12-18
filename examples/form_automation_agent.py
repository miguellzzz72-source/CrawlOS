"""A browser/form automation agent with a human approval gate before submit.

Run it:
    python examples/form_automation_agent.py
"""

import os

from crawlos import CRAWLOS, CRAWLOSClient

APP_NAME = "form-automation-agent"
DB_PATH = os.path.abspath("form_automation_agent.sqlite")
SYSTEM_DB_URL = os.environ.get("CRAWLOS_SYSTEM_DATABASE_URL") or f"sqlite:///{DB_PATH}"

CRAWLOS(config={"name": APP_NAME, "system_database_url": SYSTEM_DB_URL})


@CRAWLOS.tool()
def open_form(url: str) -> str:
    print(f"[tool] opening {url}")
    return "form-1"


@CRAWLOS.tool()
def fill_field(form_id: str, field: str, value: str) -> None:
    print(f"[tool] {form_id}.{field} = {value!r}")


@CRAWLOS.tool()
def submit_form(form_id: str) -> str:
    print(f"[tool] submitting {form_id}")
    return f"submitted-{form_id}"


@CRAWLOS.workflow()
def form_agent(url: str) -> str:
    CRAWLOS.set_budget(max_tool_calls=10)

    form_id = open_form(url)
    fill_field(form_id, "name", "Ana")
    fill_field(form_id, "email", "ana@example.test")

    if not CRAWLOS.await_approval("submit-form", timeout_seconds=30):
        return "cancelled"

    return submit_form(form_id)


if __name__ == "__main__":
    CRAWLOS.launch()
    handle = CRAWLOS.start_workflow(form_agent, "https://example.test/form")
    client = CRAWLOSClient(system_database_url=SYSTEM_DB_URL)
    client.approve(
        handle.workflow_id,
        topic="submit-form",
        approver="demo-manager",
        note="looks good",
    )
    client.destroy()
    print("[demo] result:", handle.get_result())
    CRAWLOS.destroy()
