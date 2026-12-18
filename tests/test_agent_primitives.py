"""Tests for agent-native primitives: durable tools, budgets and approvals."""

from typing import Any, List

import pytest

from crawlos import (
    CRAWLOS,
    CRAWLOSApprovalTimeoutError,
    CRAWLOSBudgetExceededError,
    CRAWLOSClient,
)
from crawlos._error import CRAWLOSException
from tests.conftest import reexecute_workflow_by_id


def test_tool_is_durable_and_counted(crawlos: CRAWLOS) -> None:
    calls: List[int] = []

    @CRAWLOS.tool()
    def charge(amount: int) -> str:
        calls.append(amount)
        return f"charged-{amount}"

    @CRAWLOS.workflow()
    def run() -> Any:
        CRAWLOS.set_budget(max_tool_calls=2, max_cost_usd=1.0)
        first = charge(10)
        CRAWLOS.record_usage(cost_usd=0.25, tokens=100)
        second = charge(20)
        return first, second, CRAWLOS.get_budget()

    handle = CRAWLOS.start_workflow(run)
    first, second, budget = handle.get_result()
    assert (first, second) == ("charged-10", "charged-20")
    assert calls == [10, 20]
    assert budget["limits"]["max_tool_calls"] == 2
    assert budget["usage"] == {"tokens": 100, "cost_usd": 0.25, "tool_calls": 2}
    assert budget["exceeded"] is None

    # Replaying the persisted run reuses checkpointed tool results instead of
    # executing the tools again.
    replayed = reexecute_workflow_by_id(crawlos, handle.workflow_id).get_result()
    assert replayed[:2] == ("charged-10", "charged-20")
    assert calls == [10, 20]


def test_tool_call_budget_stops_before_extra_call(crawlos: CRAWLOS) -> None:
    calls: List[int] = []

    @CRAWLOS.tool()
    def charge(amount: int) -> str:
        calls.append(amount)
        return f"charged-{amount}"

    @CRAWLOS.workflow()
    def runaway() -> None:
        CRAWLOS.set_budget(max_tool_calls=1)
        charge(1)
        charge(2)

    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        CRAWLOS.start_workflow(runaway).get_result()
    assert exc_info.value.limit_name == "max_tool_calls"
    assert calls == [1]


def test_cost_budget_exceeded(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def expensive() -> None:
        CRAWLOS.set_budget(max_cost_usd=0.5)
        CRAWLOS.record_usage(cost_usd=0.3)
        CRAWLOS.record_usage(cost_usd=0.3)

    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        CRAWLOS.start_workflow(expensive).get_result()
    assert exc_info.value.limit_name == "max_cost_usd"
    assert exc_info.value.usage["cost_usd"] == pytest.approx(0.6)


def test_token_budget_exceeded(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def chatty() -> None:
        CRAWLOS.set_budget(max_tokens=100)
        CRAWLOS.record_usage(tokens=80)
        CRAWLOS.record_usage(tokens=30)

    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        CRAWLOS.start_workflow(chatty).get_result()
    assert exc_info.value.limit_name == "max_tokens"
    assert exc_info.value.usage["tokens"] == 110


def test_budget_validation() -> None:
    with pytest.raises(CRAWLOSException):
        CRAWLOS.set_budget()
    with pytest.raises(CRAWLOSException):
        CRAWLOS.set_budget(max_tokens=0)
    with pytest.raises(CRAWLOSException):
        CRAWLOS.set_budget(max_tokens=True)  # type: ignore[arg-type]


def test_approval_approved(crawlos: CRAWLOS, client: CRAWLOSClient) -> None:
    @CRAWLOS.workflow()
    def approve_me() -> str:
        return "approved" if CRAWLOS.await_approval("approval") else "rejected"

    handle = CRAWLOS.start_workflow(approve_me)
    client.approve(handle.workflow_id, approver="joao", note="ok")
    assert handle.get_result() == "approved"


def test_approval_rejected(crawlos: CRAWLOS, client: CRAWLOSClient) -> None:
    @CRAWLOS.workflow()
    def approve_me() -> str:
        return "approved" if CRAWLOS.await_approval("approval") else "rejected"

    handle = CRAWLOS.start_workflow(approve_me)
    client.reject(handle.workflow_id, approver="joao", note="no")
    assert handle.get_result() == "rejected"


def test_approval_timeout_denies(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def approve_me() -> bool:
        return CRAWLOS.await_approval("nobody-answers", timeout_seconds=0.1)

    assert CRAWLOS.start_workflow(approve_me).get_result() is False


def test_approval_timeout_raises(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def approve_me() -> bool:
        return CRAWLOS.await_approval(
            "nobody-answers", timeout_seconds=0.1, on_timeout="raise"
        )

    with pytest.raises(CRAWLOSApprovalTimeoutError):
        CRAWLOS.start_workflow(approve_me).get_result()


def test_tool_schemas_and_call_tool(crawlos: CRAWLOS) -> None:
    @CRAWLOS.tool(
        name="refund",
        description="Issue a refund for an order",
        parameters={
            "type": "object",
            "properties": {"order_id": {"type": "string"}},
            "required": ["order_id"],
        },
    )
    def issue_refund(order_id: str) -> str:
        return f"refund-{order_id}"

    @CRAWLOS.workflow()
    def agent() -> str:
        return CRAWLOS.call_tool("refund", {"order_id": "42"})

    assert CRAWLOS.start_workflow(agent).get_result() == "refund-42"

    tools = {tool["name"]: tool for tool in CRAWLOS.list_tools()}
    assert tools["refund"]["description"] == "Issue a refund for an order"
    assert tools["refund"]["parameters"]["required"] == ["order_id"]

    openai = {s["function"]["name"]: s for s in CRAWLOS.tool_schemas("openai")}
    assert openai["refund"]["type"] == "function"
    assert openai["refund"]["function"]["parameters"]["required"] == ["order_id"]

    anthropic = {s["name"]: s for s in CRAWLOS.tool_schemas("anthropic")}
    assert anthropic["refund"]["input_schema"]["required"] == ["order_id"]

    with pytest.raises(CRAWLOSException):
        CRAWLOS.call_tool("missing-tool", {})


def test_workflow_decorator_budget(crawlos: CRAWLOS) -> None:
    @CRAWLOS.tool()
    def ping() -> str:
        return "pong"

    @CRAWLOS.workflow(budget={"max_tool_calls": 1, "max_cost_usd": 0.5})
    def run() -> None:
        ping()
        ping()

    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        CRAWLOS.start_workflow(run).get_result()
    assert exc_info.value.limit_name == "max_tool_calls"

    with pytest.raises(CRAWLOSException):
        CRAWLOS.workflow(budget={"unknown": 1})


def test_client_reads_budget(crawlos: CRAWLOS, client: CRAWLOSClient) -> None:
    @CRAWLOS.workflow(budget={"max_tool_calls": 5})
    def run() -> str:
        CRAWLOS.record_usage(tokens=50, cost_usd=0.01)
        return "ok"

    handle = CRAWLOS.start_workflow(run)
    assert handle.get_result() == "ok"
    budget = client.get_budget(handle.workflow_id)
    assert budget["limits"]["max_tool_calls"] == 5
    assert budget["usage"] == {"tokens": 50, "cost_usd": 0.01, "tool_calls": 0}
    assert budget["exceeded"] is None


def test_client_reads_approval_state(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    @CRAWLOS.workflow()
    def approve_me() -> str:
        approved = CRAWLOS.await_approval(
            "approval", prompt="refund $149", details={"amount": 149}
        )
        return "approved" if approved else "rejected"

    handle = CRAWLOS.start_workflow(approve_me)
    client.approve(handle.workflow_id, approver="joao", note="ok")
    assert handle.get_result() == "approved"

    approval = client.get_approval(handle.workflow_id, "approval")
    assert approval is not None
    assert approval["status"] == "approved"
    assert approval["approved"] is True
    assert approval["approver"] == "joao"
    assert approval["note"] == "ok"
    assert approval["prompt"] == "refund $149"
    assert approval["details"] == {"amount": 149}

    approvals = client.list_approvals(handle.workflow_id)
    assert [a["topic"] for a in approvals] == ["approval"]
