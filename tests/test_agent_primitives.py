"""Tests for agent-native primitives: durable tools, budgets and approvals."""

import asyncio
import time
from typing import Any, Dict, List, cast

import pytest

from crawlos import (
    CRAWLOS,
    CRAWLOSApprovalTimeoutError,
    CRAWLOSBudgetExceededError,
    CRAWLOSClient,
    SetWorkflowID,
)
from crawlos._error import (
    CRAWLOSAwaitedWorkflowCancelledError,
    CRAWLOSException,
)
from tests.conftest import reexecute_workflow_by_id, retry_until_success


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
        CRAWLOS.set_budget(max_tokens=True)
    with pytest.raises(CRAWLOSException):
        CRAWLOS.set_budget(pause_suspend="yes")  # type: ignore[arg-type]
    with pytest.raises(CRAWLOSException):
        CRAWLOS.workflow(budget={"max_tool_calls": 1, "pause_suspend": "yes"})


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
    def agent() -> Any:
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


def test_client_reads_approval_state(crawlos: CRAWLOS, client: CRAWLOSClient) -> None:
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


def test_tool_call_idempotency_key_is_stable_across_replay(
    crawlos: CRAWLOS,
) -> None:
    keys: List[str] = []
    calls: List[int] = []

    @CRAWLOS.tool()
    def charge(amount: int) -> str:
        key = CRAWLOS.tool_call_id
        assert key is not None
        keys.append(key)
        calls.append(amount)
        return f"charged-{amount}"

    @CRAWLOS.workflow()
    def run() -> Any:
        CRAWLOS.set_budget(max_tool_calls=3, max_cost_usd=1.0)
        first = charge(10)
        second = charge(20)
        return first, second, CRAWLOS.tool_call_id

    handle = CRAWLOS.start_workflow(run)
    first, second, outside = handle.get_result()
    assert (first, second, outside) == ("charged-10", "charged-20", None)
    assert len(keys) == 2 and len(set(keys)) == 2
    for key in keys:
        prefix, fid = key.rsplit(":", 1)
        assert prefix == handle.workflow_id
        assert fid.isdigit()

    replayed = reexecute_workflow_by_id(crawlos, handle.workflow_id).get_result()
    assert replayed[:3] == (first, second, outside)
    assert len(keys) == 2  # Tool bodies did not run again.
    assert calls == [10, 20]

    # Outside a tool call there is no idempotency key.
    assert CRAWLOS.tool_call_id is None
    assert CRAWLOS.idempotency_key is None


def test_tool_durable_retry_reuses_idempotency_key(crawlos: CRAWLOS) -> None:
    keys: List[str] = []
    attempts = {"count": 0}

    @CRAWLOS.tool(
        retries_allowed=True,
        max_attempts=2,
        interval_seconds=0.01,
        backoff_rate=1.0,
        should_retry=lambda _: True,
        durable_retries=True,
    )
    def flaky() -> str:
        attempts["count"] += 1
        key = CRAWLOS.idempotency_key
        assert key is not None
        keys.append(key)
        if attempts["count"] < 2:
            raise ValueError("transient")
        return "ok"

    @CRAWLOS.workflow()
    def run() -> Any:
        CRAWLOS.set_budget(max_tool_calls=5)
        result = flaky()
        return result, CRAWLOS.get_budget()

    result, budget = CRAWLOS.start_workflow(run).get_result()
    assert result == "ok"
    assert attempts["count"] == 2
    assert len(keys) == 2 and keys[0] == keys[1]
    assert budget["usage"]["tool_calls"] == 1


def test_pause_policy_resumes_via_extend_budget(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    calls: List[int] = []

    @CRAWLOS.tool()
    def charge(amount: int) -> int:
        calls.append(amount)
        return amount

    @CRAWLOS.workflow()
    def run() -> Any:
        CRAWLOS.set_budget(
            max_tool_calls=1, on_exceed="pause", pause_timeout_seconds=30
        )
        charge(1)
        charge(2)
        return CRAWLOS.get_budget()

    handle = CRAWLOS.start_workflow(run)

    def is_paused() -> bool:
        exceeded = client.get_budget(handle.workflow_id).get("exceeded") or {}
        if exceeded.get("policy") != "pause" or "resolved_at_epoch_ms" in exceeded:
            raise AssertionError(f"not paused yet: {exceeded}")
        return True

    retry_until_success(is_paused, interval=0.05, max_attempts=200)
    assert calls == [1]

    merged = client.extend_budget(
        handle.workflow_id,
        add={"max_tool_calls": 2},
        approver="boss",
        note="approved extra spend",
    )
    assert merged["max_tool_calls"] == 3

    budget = handle.get_result()
    assert calls == [1, 2]
    assert budget["limits"]["max_tool_calls"] == 3
    assert budget["source"] == "resume"
    assert budget["usage"]["tool_calls"] == 2
    assert budget["exceeded"]["resolved_by"] == "boss"
    assert budget["exceeded"]["resolution_note"] == "approved extra spend"

    replayed = reexecute_workflow_by_id(crawlos, handle.workflow_id).get_result()
    assert replayed["limits"]["max_tool_calls"] == 3
    assert replayed["source"] == "resume"
    assert replayed["exceeded"]["resolved_by"] == "boss"
    assert calls == [1, 2]


def test_pause_policy_times_out_as_failure(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    calls: List[int] = []

    @CRAWLOS.tool()
    def charge(amount: int) -> int:
        calls.append(amount)
        return amount

    @CRAWLOS.workflow()
    def run() -> None:
        CRAWLOS.set_budget(
            max_tool_calls=1, on_exceed="pause", pause_timeout_seconds=0.2
        )
        charge(1)
        charge(2)

    handle = CRAWLOS.start_workflow(run)
    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        handle.get_result()
    assert exc_info.value.limit_name == "max_tool_calls"
    assert calls == [1]

    budget = client.get_budget(handle.workflow_id)
    assert budget["exceeded"]["timed_out"] is True
    assert budget["exceeded"]["policy"] == "fail"


def test_cancel_policy_cancels_the_workflow(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    calls: List[int] = []

    @CRAWLOS.tool()
    def charge(amount: int) -> int:
        calls.append(amount)
        return amount

    @CRAWLOS.workflow()
    def run() -> None:
        CRAWLOS.set_budget(max_tool_calls=1, on_exceed="cancel")
        charge(1)
        charge(2)

    handle = CRAWLOS.start_workflow(run)
    with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError) as exc_info:
        handle.get_result()
    assert handle.workflow_id in str(exc_info.value)
    assert calls == [1]
    assert client.get_budget(handle.workflow_id)["exceeded"]["policy"] == "cancel"
    assert handle.get_status().status == "CANCELLED"


def test_duration_budget_and_replay_determinism(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def short_run() -> str:
        CRAWLOS.set_budget(max_duration_seconds=1.0)
        CRAWLOS.record_usage(tokens=1)
        return "done"

    @CRAWLOS.workflow()
    def too_slow() -> None:
        # Generous margin over 1s so slow DB round-trips under parallel CI load
        # cannot push the first record_usage past the duration budget.
        CRAWLOS.set_budget(max_duration_seconds=1.0)
        CRAWLOS.record_usage(tokens=1)
        time.sleep(1.5)
        CRAWLOS.record_usage(tokens=1)

    handle = CRAWLOS.start_workflow(short_run)
    assert handle.get_result() == "done"
    # Replaying long after the wall-clock deadline still uses the checkpointed
    # clock, so the same run passes instead of failing nondeterministically.
    time.sleep(1.1)
    assert reexecute_workflow_by_id(crawlos, handle.workflow_id).get_result() == "done"

    slow_handle = CRAWLOS.start_workflow(too_slow)
    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        slow_handle.get_result()
    assert exc_info.value.limit_name == "max_duration_seconds"
    assert exc_info.value.usage["tokens"] == 2


def test_record_llm_usage_openai_and_anthropic(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def run() -> Any:
        CRAWLOS.set_budget(max_tokens=1000, max_cost_usd=1.0)
        CRAWLOS.record_llm_usage(
            {"usage": {"prompt_tokens": 100, "completion_tokens": 50}},
            input_cost_per_1m=1.0,
            output_cost_per_1m=2.0,
        )
        CRAWLOS.record_llm_usage(
            type(
                "Response",
                (),
                {
                    "usage": type(
                        "Usage", (), {"input_tokens": 10, "output_tokens": 20}
                    )()
                },
            )()
        )
        return CRAWLOS.get_budget()

    budget = CRAWLOS.start_workflow(run).get_result()
    assert budget["usage"]["tokens"] == 180
    assert budget["usage"]["cost_usd"] == pytest.approx(0.0002)


def test_nested_workflow_budget_scope_is_isolated(crawlos: CRAWLOS) -> None:
    calls: List[int] = []

    @CRAWLOS.tool()
    def charge(amount: int) -> int:
        calls.append(amount)
        return amount

    @CRAWLOS.workflow()
    def child() -> str:
        CRAWLOS.set_budget(max_tool_calls=100)
        charge(99)
        return "child"

    @CRAWLOS.workflow()
    def parent() -> str:
        CRAWLOS.set_budget(max_tool_calls=1, max_cost_usd=1.0)
        charge(1)
        result = child()
        charge(2)
        return result

    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        CRAWLOS.start_workflow(parent).get_result()
    assert exc_info.value.limit_name == "max_tool_calls"
    assert calls == [1, 99]


@pytest.mark.asyncio
async def test_async_budget_apis_and_decorator_budget(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    calls: List[int] = []

    @CRAWLOS.tool()
    async def spend(amount: int) -> int:
        await asyncio.sleep(0)
        calls.append(amount)
        return amount

    @CRAWLOS.workflow(
        budget={"max_tool_calls": 2, "max_cost_usd": 1.0, "max_tokens": 100}
    )
    async def decorated() -> Any:
        await spend(1)
        await CRAWLOS.record_usage_async(tokens=10, cost_usd=0.01)
        await spend(2)
        return await CRAWLOS.get_budget_async()

    handle = await CRAWLOS.start_workflow_async(decorated)
    budget = await handle.get_result()
    assert calls == [1, 2]
    assert budget["limits"]["max_tool_calls"] == 2
    assert budget["usage"] == {"tokens": 10, "cost_usd": 0.01, "tool_calls": 2}
    assert budget["source"] == "decorator"

    # The sync start path must also apply the decorator budget inside the async body.
    calls.clear()
    budget = cast(Dict[str, Any], CRAWLOS.start_workflow(decorated).get_result())
    assert calls == [1, 2]
    assert budget["usage"]["tool_calls"] == 2
    assert budget["source"] == "decorator"

    @CRAWLOS.workflow()
    async def limited() -> None:
        await CRAWLOS.set_budget_async(max_tool_calls=1)
        await spend(1)
        await spend(2)

    calls.clear()
    handle = await CRAWLOS.start_workflow_async(limited)
    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        await handle.get_result()
    assert exc_info.value.limit_name == "max_tool_calls"
    assert calls == [1]  # The second call is blocked before its body runs.
    budget = client.get_budget(handle.workflow_id)
    assert budget["exceeded"]["limit_name"] == "max_tool_calls"

    @CRAWLOS.workflow()
    async def llm_call() -> None:
        await CRAWLOS.set_budget_async(max_tokens=100)
        await CRAWLOS.record_llm_usage_async(
            {"usage": {"prompt_tokens": 60, "completion_tokens": 50}},
            input_cost_per_1m=2.0,
            output_cost_per_1m=3.0,
        )

    handle = await CRAWLOS.start_workflow_async(llm_call)
    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        await handle.get_result()
    assert exc_info.value.limit_name == "max_tokens"
    budget = client.get_budget(handle.workflow_id)
    assert budget["usage"]["tokens"] == 110
    assert budget["usage"]["cost_usd"] == pytest.approx(0.00027)


@pytest.mark.asyncio
async def test_async_workflow_decorator_budget(crawlos: CRAWLOS) -> None:
    calls: List[int] = []

    @CRAWLOS.tool()
    async def spend(amount: int) -> int:
        await asyncio.sleep(0)
        calls.append(amount)
        return amount

    @CRAWLOS.workflow(budget={"max_tool_calls": 1})
    async def run() -> None:
        await spend(1)
        await spend(2)

    with SetWorkflowID(f"direct-async-budget-{time.time_ns()}"):
        with pytest.raises(CRAWLOSBudgetExceededError):
            await run()
    assert calls == [1]


@pytest.mark.asyncio
async def test_async_pause_and_cancel_policies(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    calls: List[int] = []

    @CRAWLOS.tool()
    async def spend(amount: int) -> int:
        await asyncio.sleep(0)
        calls.append(amount)
        return amount

    @CRAWLOS.workflow()
    async def pausable() -> Any:
        await CRAWLOS.set_budget_async(
            max_tool_calls=1, on_exceed="pause", pause_timeout_seconds=30
        )
        await spend(1)
        await spend(2)
        return await CRAWLOS.get_budget_async()

    handle = await CRAWLOS.start_workflow_async(pausable)
    for _ in range(400):
        exceeded = client.get_budget(handle.workflow_id).get("exceeded") or {}
        if exceeded.get("policy") == "pause" and "resolved_at_epoch_ms" not in exceeded:
            break
        await asyncio.sleep(0.05)
    else:
        raise AssertionError(
            f"async workflow never paused: {client.get_budget(handle.workflow_id)}"
        )
    assert calls == [1]
    client.extend_budget(
        handle.workflow_id,
        add={"max_tool_calls": 1},
        approver="async-boss",
    )
    budget = await handle.get_result()
    assert calls == [1, 2]
    assert budget["limits"]["max_tool_calls"] == 2
    assert budget["source"] == "resume"
    assert budget["exceeded"]["resolved_by"] == "async-boss"

    @CRAWLOS.workflow()
    async def cancellable() -> None:
        await CRAWLOS.set_budget_async(max_tool_calls=1, on_exceed="cancel")
        await spend(1)
        await spend(2)

    calls.clear()
    handle = await CRAWLOS.start_workflow_async(cancellable)
    with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
        await handle.get_result()
    assert calls == [1]
    assert client.get_budget(handle.workflow_id)["exceeded"]["policy"] == "cancel"
    status = await handle.get_status()
    assert status.status == "CANCELLED"


def test_pause_policy_inside_step_falls_back_to_fail(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    @CRAWLOS.tool()
    def expensive() -> None:
        CRAWLOS.record_usage(cost_usd=0.10)

    @CRAWLOS.workflow()
    def run() -> None:
        CRAWLOS.set_budget(
            max_cost_usd=0.05, on_exceed="pause", pause_timeout_seconds=30
        )
        expensive()

    handle = CRAWLOS.start_workflow(run)
    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        handle.get_result()
    assert exc_info.value.limit_name == "max_cost_usd"
    assert exc_info.value.policy == "fail"
    budget = client.get_budget(handle.workflow_id)
    assert budget["usage"]["cost_usd"] == pytest.approx(0.10)
    assert budget["exceeded"]["policy"] == "fail"
    assert "timed_out" not in budget["exceeded"]
    assert "resolved_at_epoch_ms" not in budget["exceeded"]


@pytest.mark.asyncio
async def test_async_pause_policy_inside_step_falls_back_to_fail(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    @CRAWLOS.tool()
    async def expensive() -> None:
        await asyncio.sleep(0)
        await CRAWLOS.record_usage_async(cost_usd=0.10)

    @CRAWLOS.workflow()
    async def run() -> None:
        await CRAWLOS.set_budget_async(
            max_cost_usd=0.05, on_exceed="pause", pause_timeout_seconds=30
        )
        await expensive()

    handle = await CRAWLOS.start_workflow_async(run)
    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        await handle.get_result()
    assert exc_info.value.limit_name == "max_cost_usd"
    assert exc_info.value.policy == "fail"
    budget = client.get_budget(handle.workflow_id)
    assert budget["usage"]["cost_usd"] == pytest.approx(0.10)
    assert budget["exceeded"]["policy"] == "fail"
    assert "timed_out" not in budget["exceeded"]


def test_insufficient_budget_extension_fails_and_is_recorded(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    @CRAWLOS.tool()
    def charge(amount: int) -> int:
        return amount

    @CRAWLOS.workflow()
    def run() -> None:
        CRAWLOS.set_budget(
            max_tool_calls=1, on_exceed="pause", pause_timeout_seconds=30
        )
        charge(1)
        charge(2)

    handle = CRAWLOS.start_workflow(run)

    def is_paused() -> bool:
        exceeded = client.get_budget(handle.workflow_id).get("exceeded") or {}
        if exceeded.get("policy") != "pause" or "resolved_at_epoch_ms" in exceeded:
            raise AssertionError(f"not paused yet: {exceeded}")
        return True

    retry_until_success(is_paused, interval=0.05, max_attempts=200)
    client.extend_budget(
        handle.workflow_id,
        limits={"max_tool_calls": 1},
        approver="boss",
        note="not enough extra room",
    )
    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        handle.get_result()
    assert exc_info.value.policy == "fail"
    assert exc_info.value.limit_name == "max_tool_calls"
    exceeded = client.get_budget(handle.workflow_id)["exceeded"]
    assert exceeded["policy"] == "fail"
    assert exceeded["limit"] == 1
    assert exceeded["value"] == 2
    assert exceeded["resolved_by"] == "boss"
    assert exceeded["resolution_note"] == "not enough extra room"


@pytest.mark.asyncio
async def test_sync_budget_apis_and_sync_tool_in_async_body_fail_clearly(
    crawlos: CRAWLOS,
) -> None:
    @CRAWLOS.tool()
    def sync_tool() -> str:
        return "unreachable"

    @CRAWLOS.workflow()
    async def misuse() -> List[Any]:
        await CRAWLOS.set_budget_async(max_tokens=10, max_tool_calls=5)
        messages = []
        for name, call in (
            ("set_budget_async", lambda: CRAWLOS.set_budget(max_tokens=10)),
            ("record_usage_async", lambda: CRAWLOS.record_usage(tokens=1)),
            ("get_budget_async", lambda: CRAWLOS.get_budget()),
            (
                "record_llm_usage_async",
                lambda: CRAWLOS.record_llm_usage(
                    {"usage": {"prompt_tokens": 1, "completion_tokens": 0}}
                ),
            ),
        ):
            try:
                call()
            except CRAWLOSException as e:
                messages.append((name, name in str(e), "await CRAWLOS." in str(e)))
            else:
                messages.append((name, False, False))
        try:
            sync_tool()
        except CRAWLOSException as e:
            messages.append(("tool", "async def" in str(e), "sync_tool" in str(e)))
        else:
            messages.append(("tool", False, False))
        return messages

    handle = await CRAWLOS.start_workflow_async(misuse)
    results = await handle.get_result()
    assert results == [
        ("set_budget_async", True, True),
        ("record_usage_async", True, True),
        ("get_budget_async", True, True),
        ("record_llm_usage_async", True, True),
        ("tool", True, True),
    ], results


def test_approval_suspend_without_suspend_mode_fails_clearly(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    @CRAWLOS.workflow()
    def approve_me() -> str:
        return (
            "approved"
            if CRAWLOS.await_approval("approval", timeout_seconds=1, suspend=True)
            else "rejected"
        )

    handle = CRAWLOS.start_workflow(approve_me)
    with pytest.raises(CRAWLOSException, match="requires suspend mode"):
        handle.get_result()
    approval = client.get_approval(handle.workflow_id, "approval")
    assert approval is not None
    assert approval["status"] == "error"
    assert "requires suspend mode" in approval["error"]


def test_budget_pause_suspend_without_suspend_mode_fails_clearly(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    @CRAWLOS.tool()
    def charge(amount: int) -> int:
        return amount

    @CRAWLOS.workflow()
    def run() -> None:
        CRAWLOS.set_budget(
            max_tool_calls=1,
            on_exceed="pause",
            pause_timeout_seconds=5,
            pause_suspend=True,
        )
        charge(1)
        charge(2)

    handle = CRAWLOS.start_workflow(run)
    with pytest.raises(CRAWLOSException, match="requires suspend mode"):
        handle.get_result()
    exceeded = client.get_budget(handle.workflow_id)["exceeded"]
    assert exceeded["policy"] == "fail"
    assert "requires suspend mode" in exceeded["error"]


@pytest.mark.asyncio
async def test_async_approval_and_suspend_failure(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    @CRAWLOS.workflow()
    async def approve_me() -> str:
        approved = await CRAWLOS.await_approval_async("approval", timeout_seconds=5)
        return "approved" if approved else "rejected"

    handle = await CRAWLOS.start_workflow_async(approve_me)
    client.approve(handle.workflow_id, approver="joao", note="ok")
    assert await handle.get_result() == "approved"

    @CRAWLOS.workflow()
    async def suspend_me() -> str:
        approved = await CRAWLOS.await_approval_async(
            "approval", timeout_seconds=1, suspend=True
        )
        return "approved" if approved else "rejected"

    suspend_handle = await CRAWLOS.start_workflow_async(suspend_me)
    with pytest.raises(CRAWLOSException, match="requires suspend mode"):
        await suspend_handle.get_result()

    @CRAWLOS.workflow()
    async def misuse() -> bool:
        try:
            CRAWLOS.await_approval("approval")
        except CRAWLOSException as exc:
            return "await_approval_async" in str(exc)
        return False

    assert await (await CRAWLOS.start_workflow_async(misuse)).get_result() is True


@pytest.mark.asyncio
async def test_async_budget_pause_suspend_without_suspend_mode_fails(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    @CRAWLOS.tool()
    async def charge(amount: int) -> int:
        return amount

    @CRAWLOS.workflow()
    async def run() -> None:
        await CRAWLOS.set_budget_async(
            max_tool_calls=1,
            on_exceed="pause",
            pause_timeout_seconds=5,
            pause_suspend=True,
        )
        await charge(1)
        await charge(2)

    handle = await CRAWLOS.start_workflow_async(run)
    with pytest.raises(CRAWLOSException, match="requires suspend mode"):
        await handle.get_result()
    exceeded = client.get_budget(handle.workflow_id)["exceeded"]
    assert exceeded["policy"] == "fail"
    assert "requires suspend mode" in exceeded["error"]


def test_repeated_approvals_keep_each_attempt(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    @CRAWLOS.workflow()
    def two_approvals() -> str:
        first = CRAWLOS.await_approval("approval", timeout_seconds=5)
        second = CRAWLOS.await_approval("approval", timeout_seconds=5)
        return f"{first}-{second}"

    def wait_for(attempt: int, status: str) -> None:
        def check() -> bool:
            approval = client.get_approval(handle.workflow_id, "approval")
            if (
                approval is None
                or approval.get("attempt") != attempt
                or approval.get("status") != status
            ):
                raise AssertionError(f"not at {attempt}/{status}: {approval}")
            return True

        retry_until_success(check, interval=0.02, max_attempts=200)

    handle = CRAWLOS.start_workflow(two_approvals)
    wait_for(1, "pending")
    client.approve(handle.workflow_id, approver="first", note="one")
    wait_for(2, "pending")
    client.approve(handle.workflow_id, approver="second", note="two")
    assert handle.get_result() == "True-True"

    approvals = client.list_approvals(handle.workflow_id)
    assert [(a["attempt"], a["status"], a["approver"]) for a in approvals] == [
        (1, "approved", "first"),
        (2, "approved", "second"),
    ]
    latest = client.get_approval(handle.workflow_id, "approval")
    assert latest is not None
    assert latest["attempt"] == 2
    assert latest["approver"] == "second"
    assert latest["note"] == "two"


@pytest.mark.asyncio
async def test_async_repeated_approvals_keep_each_attempt(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    @CRAWLOS.workflow()
    async def two_approvals() -> str:
        first = await CRAWLOS.await_approval_async("approval", timeout_seconds=5)
        second = await CRAWLOS.await_approval_async("approval", timeout_seconds=5)
        return f"{first}-{second}"

    def wait_for(attempt: int) -> None:
        def check() -> bool:
            approval = client.get_approval(handle.workflow_id, "approval")
            if (
                approval is None
                or approval.get("attempt") != attempt
                or approval.get("status") != "pending"
            ):
                raise AssertionError(f"not at {attempt}: {approval}")
            return True

        retry_until_success(check, interval=0.02, max_attempts=200)

    handle = await CRAWLOS.start_workflow_async(two_approvals)
    await asyncio.to_thread(wait_for, 1)
    client.approve(handle.workflow_id, approver="first")
    await asyncio.to_thread(wait_for, 2)
    client.approve(handle.workflow_id, approver="second")
    assert await handle.get_result() == "True-True"

    approvals = client.list_approvals(handle.workflow_id)
    assert [a["attempt"] for a in approvals] == [1, 2]
    assert [a["approver"] for a in approvals] == ["first", "second"]
    latest = client.get_approval(handle.workflow_id, "approval")
    assert latest is not None
    assert latest["attempt"] == 2


def test_next_approval_attempt_uses_highest_not_count() -> None:
    from crawlos._agent import _next_approval_attempt

    assert _next_approval_attempt([], "t") == 1
    # Legacy unnumbered key is attempt 0, so the first numbered attempt is 1.
    assert _next_approval_attempt(["approval:t"], "t") == 1
    assert _next_approval_attempt(["approval:t", "approval:t:1"], "t") == 2
    # Gaps (e.g. a deleted attempt record) must not reuse an existing number:
    # a count-based scheme would return 3 here and overwrite attempt 3.
    assert _next_approval_attempt(["approval:t:1", "approval:t:3"], "t") == 4
    # Other topics sharing a prefix must not leak into the numbering.
    assert _next_approval_attempt(["approval:t-other:9"], "t") == 1
    assert _next_approval_attempt(["approval:t:x"], "t") == 1
