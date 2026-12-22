"""Tests for budgets shared between a parent workflow and its child workflows."""

import asyncio
from typing import Any, List

import pytest

from crawlos import (
    CRAWLOS,
    CRAWLOSBudgetExceededError,
    CRAWLOSClient,
    SetWorkflowID,
)
from tests.conftest import reexecute_workflow_by_id, retry_until_success


def test_child_workflow_shares_parent_budget(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    calls: List[int] = []

    @CRAWLOS.tool()
    def charge(amount: int) -> int:
        calls.append(amount)
        return amount

    @CRAWLOS.workflow()
    def child() -> str:
        charge(2)
        return "child-ok"

    @CRAWLOS.workflow(budget={"max_tool_calls": 2})
    def parent() -> Any:
        charge(1)
        with SetWorkflowID("shared-child"):
            result = child()
        return result, CRAWLOS.get_budget()

    handle = CRAWLOS.start_workflow(parent)
    result, budget = handle.get_result()
    assert result == "child-ok"
    assert calls == [1, 2]
    assert budget["usage"] == {"tokens": 0, "cost_usd": 0.0, "tool_calls": 2}
    assert budget["limits"]["max_tool_calls"] == 2

    assert client.get_budget(handle.workflow_id)["usage"]["tool_calls"] == 2
    child_budget = client.get_budget("shared-child")
    assert child_budget["usage"]["tool_calls"] == 2
    assert child_budget["limits"]["max_tool_calls"] == 2

    # Replaying the parent reuses both the parent's and the child's checkpoints
    # and does not double-count shared usage.
    replayed = reexecute_workflow_by_id(crawlos, handle.workflow_id).get_result()
    assert replayed[0] == "child-ok"
    assert replayed[1]["usage"]["tool_calls"] == 2
    assert calls == [1, 2]


def test_child_cannot_exceed_shared_budget(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    calls: List[int] = []

    @CRAWLOS.tool()
    def charge(amount: int) -> int:
        calls.append(amount)
        return amount

    @CRAWLOS.workflow()
    def child() -> str:
        charge(2)
        charge(3)
        return "unreachable"

    @CRAWLOS.workflow(budget={"max_tool_calls": 2})
    def parent() -> str:
        charge(1)
        return child()

    handle = CRAWLOS.start_workflow(parent)
    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        handle.get_result()
    assert exc_info.value.limit_name == "max_tool_calls"
    assert calls == [1, 2]
    assert client.get_budget(handle.workflow_id)["usage"]["tool_calls"] == 3


def test_parent_sees_usage_spent_by_child(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    calls: List[int] = []

    @CRAWLOS.tool()
    def charge(amount: int) -> int:
        calls.append(amount)
        return amount

    @CRAWLOS.workflow()
    def child() -> str:
        charge(2)
        return "ok"

    @CRAWLOS.workflow(budget={"max_tool_calls": 2})
    def parent() -> str:
        charge(1)
        child()
        charge(3)
        return "unreachable"

    handle = CRAWLOS.start_workflow(parent)
    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        handle.get_result()
    assert exc_info.value.limit_name == "max_tool_calls"
    assert calls == [1, 2]
    assert client.get_budget(handle.workflow_id)["usage"]["tool_calls"] == 3


def test_child_with_own_budget_is_independent(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    calls: List[int] = []

    @CRAWLOS.tool()
    def charge(amount: int) -> int:
        calls.append(amount)
        return amount

    @CRAWLOS.workflow(budget={"max_tool_calls": 5})
    def child() -> str:
        charge(2)
        charge(3)
        return "child-ok"

    @CRAWLOS.workflow(budget={"max_tool_calls": 1})
    def parent() -> Any:
        charge(1)
        with SetWorkflowID("independent-child"):
            result = child()
        return result, CRAWLOS.get_budget()

    handle = CRAWLOS.start_workflow(parent)
    result, parent_budget = handle.get_result()
    assert result == "child-ok"
    assert calls == [1, 2, 3]
    assert parent_budget["usage"]["tool_calls"] == 1
    assert parent_budget["limits"]["max_tool_calls"] == 1

    child_budget = client.get_budget("independent-child")
    assert child_budget["usage"]["tool_calls"] == 2
    assert child_budget["limits"]["max_tool_calls"] == 5


def test_shared_budget_pause_resumes_from_child(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    calls: List[int] = []

    @CRAWLOS.tool()
    def charge(amount: int) -> int:
        calls.append(amount)
        return amount

    @CRAWLOS.workflow()
    def child() -> str:
        charge(2)
        return "child-ok"

    @CRAWLOS.workflow(
        budget={
            "max_tool_calls": 1,
            "on_exceed": "pause",
            "pause_timeout_seconds": 30,
        }
    )
    def parent() -> Any:
        charge(1)
        with SetWorkflowID("shared-paused-child"):
            result = child()
        return result, CRAWLOS.get_budget()

    handle = CRAWLOS.start_workflow(parent)

    def is_paused() -> bool:
        exceeded = client.get_budget("shared-paused-child").get("exceeded") or {}
        if exceeded.get("policy") != "pause" or "resolved_at_epoch_ms" in exceeded:
            raise AssertionError(f"not paused yet: {exceeded}")
        return True

    retry_until_success(is_paused, interval=0.05, max_attempts=200)
    assert calls == [1]

    merged = client.extend_budget(
        "shared-paused-child",
        add={"max_tool_calls": 1},
        approver="boss",
        note="extra call",
    )
    assert merged["max_tool_calls"] == 2

    result, parent_budget = handle.get_result()
    assert result == "child-ok"
    assert calls == [1, 2]
    assert parent_budget["limits"]["max_tool_calls"] == 2
    assert parent_budget["source"] == "resume"
    assert parent_budget["usage"]["tool_calls"] == 2
    assert parent_budget["exceeded"]["resolved_by"] == "boss"
    assert client.get_budget(handle.workflow_id)["usage"]["tool_calls"] == 2


def test_queued_child_inherits_parent_budget(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    CRAWLOS.register_queue("budget-queue")
    calls: List[int] = []

    @CRAWLOS.tool()
    def charge(amount: int) -> int:
        calls.append(amount)
        return amount

    @CRAWLOS.workflow()
    def child() -> str:
        charge(2)
        return "queued-child-ok"

    @CRAWLOS.workflow(budget={"max_tool_calls": 2})
    def parent() -> Any:
        charge(1)
        with SetWorkflowID("queued-budget-child"):
            handle = CRAWLOS.enqueue_workflow("budget-queue", child)
        result = handle.get_result()
        return result, handle.workflow_id, CRAWLOS.get_budget()

    handle = CRAWLOS.start_workflow(parent)
    result, child_id, budget = handle.get_result()
    assert result == "queued-child-ok"
    assert calls == [1, 2]
    assert budget["usage"]["tool_calls"] == 2
    assert client.get_budget(child_id)["usage"]["tool_calls"] == 2
    assert client.get_budget(child_id)["limits"]["max_tool_calls"] == 2


@pytest.mark.asyncio
async def test_async_child_shares_parent_budget(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    calls: List[int] = []

    @CRAWLOS.tool()
    async def charge(amount: int) -> int:
        calls.append(amount)
        return amount

    @CRAWLOS.workflow()
    async def child() -> str:
        await charge(2)
        return "child-ok"

    @CRAWLOS.workflow(budget={"max_tool_calls": 2})
    async def parent() -> Any:
        await charge(1)
        with SetWorkflowID("async-shared-child"):
            handle = await CRAWLOS.start_workflow_async(child)
        result = await handle.get_result()
        return result, await CRAWLOS.get_budget_async()

    handle = await CRAWLOS.start_workflow_async(parent)
    result, budget = await handle.get_result()
    assert result == "child-ok"
    assert calls == [1, 2]
    assert budget["usage"]["tool_calls"] == 2
    assert budget["limits"]["max_tool_calls"] == 2
    assert client.get_budget(handle.workflow_id)["usage"]["tool_calls"] == 2
    assert client.get_budget("async-shared-child")["usage"]["tool_calls"] == 2


@pytest.mark.asyncio
async def test_concurrent_children_aggregate_usage(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    @CRAWLOS.workflow()
    async def child(n: int) -> str:
        for _ in range(5):
            await CRAWLOS.record_usage_async(tokens=n, cost_usd=0.01)
        return f"child-{n}"

    @CRAWLOS.workflow(budget={"max_tokens": 1000, "max_cost_usd": 10.0})
    async def parent() -> Any:
        handles = [await CRAWLOS.start_workflow_async(child, n) for n in (1, 2, 3)]
        results = await asyncio.gather(*(h.get_result() for h in handles))
        return results, await CRAWLOS.get_budget_async()

    handle = await CRAWLOS.start_workflow_async(parent)
    results, budget = await handle.get_result()
    assert sorted(results) == ["child-1", "child-2", "child-3"]
    assert budget["usage"]["tokens"] == 30
    assert budget["usage"]["cost_usd"] == pytest.approx(0.15)
    assert budget["usage"]["tool_calls"] == 0
    assert client.get_budget(handle.workflow_id)["usage"]["tokens"] == 30
