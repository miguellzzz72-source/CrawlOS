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
