"""A sales proposal agent: durable tools plus token/cost budgets.

Run it:
    python examples/sales_proposal_agent.py
"""

import os
from typing import Any

from crawlos import CRAWLOS

APP_NAME = "sales-proposal-agent"
DB_PATH = os.path.abspath("sales_proposal_agent.sqlite")
SYSTEM_DB_URL = os.environ.get("CRAWLOS_SYSTEM_DATABASE_URL") or f"sqlite:///{DB_PATH}"

CRAWLOS(config={"name": APP_NAME, "system_database_url": SYSTEM_DB_URL})


@CRAWLOS.tool()
def enrich_lead(lead_id: str) -> dict[str, Any]:
    print(f"[tool] enriching lead {lead_id}")
    return {"lead_id": lead_id, "company": "Acme", "email": "buyer@acme.test"}


@CRAWLOS.tool()
def draft_proposal(company: str) -> str:
    print(f"[tool] drafting proposal for {company}")
    return f"Proposal for {company}: CrawlOS keeps your agents running."


@CRAWLOS.tool()
def send_proposal(email: str, proposal: str) -> str:
    print(f"[tool] sending proposal to {email}")
    return f"sent-{email}"


@CRAWLOS.workflow()
def proposal_agent(lead_id: str) -> str:
    CRAWLOS.set_budget(max_tool_calls=4, max_cost_usd=0.20, max_tokens=2000)

    lead = enrich_lead(lead_id)
    proposal = draft_proposal(lead["company"])
    CRAWLOS.record_usage(tokens=420, cost_usd=0.012)

    sent_id = send_proposal(lead["email"], proposal)
    CRAWLOS.record_usage(tokens=90, cost_usd=0.003)
    print("[agent] budget:", CRAWLOS.get_budget())
    return sent_id


if __name__ == "__main__":
    CRAWLOS.launch()
    handle = CRAWLOS.start_workflow(proposal_agent, "lead-7")
    print("[demo] result:", handle.get_result())
    CRAWLOS.destroy()
