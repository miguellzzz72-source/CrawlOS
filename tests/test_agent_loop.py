"""Tests for the durable, model-agnostic agent loop (CRAWLOS.run_agent)."""

import asyncio
import json
import time
import types
from typing import Any, Dict, List, Tuple

import pytest
import sqlalchemy as sa

from crawlos import (
    CRAWLOS,
    AgentResult,
    AgentToolCall,
    AgentTurn,
    CRAWLOSBudgetExceededError,
    CRAWLOSClient,
    parse_agent_turn,
)
from crawlos._error import CRAWLOSException, CRAWLOSUnexpectedStepError
from crawlos._schemas.system_database import SystemSchema
from tests.conftest import reexecute_workflow_by_id, retry_until_success


def _openai_tool_response(
    name: str,
    arguments: Dict[str, Any],
    *,
    call_id: str = "call_1",
    usage: Dict[str, int] | None = None,
) -> Dict[str, Any]:
    response: Dict[str, Any] = {
        "choices": [
            {
                "message": {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": call_id,
                            "type": "function",
                            "function": {
                                "name": name,
                                "arguments": json.dumps(arguments),
                            },
                        }
                    ],
                }
            }
        ]
    }
    if usage is not None:
        response["usage"] = usage
    return response


def _openai_text_response(
    text: str, *, usage: Dict[str, int] | None = None
) -> Dict[str, Any]:
    response: Dict[str, Any] = {
        "choices": [{"message": {"role": "assistant", "content": text}}]
    }
    if usage is not None:
        response["usage"] = usage
    return response


# ---------------------------------------------------------------------------
# parse_agent_turn
# ---------------------------------------------------------------------------


def test_parse_agent_turn_normalized_shapes() -> None:
    assert parse_agent_turn("done").content == "done"
    assert parse_agent_turn("done").tool_calls == []

    turn = AgentTurn(content="hi", tool_calls=[AgentToolCall("t", {"a": 1}, "id1")])
    assert parse_agent_turn(turn) is turn

    normalized = parse_agent_turn(
        {"tool_calls": [{"name": "lookup", "arguments": {"id": 1}, "id": "c1"}]}
    )
    assert normalized.tool_calls == [AgentToolCall("lookup", {"id": 1}, "c1")]

    single = parse_agent_turn({"tool_call": {"name": "lookup", "arguments": "{}"}})
    assert single.tool_calls == [AgentToolCall("lookup", {}, None)]

    assert parse_agent_turn({"final": {"ok": True}}).content == {"ok": True}
    assert parse_agent_turn({"answer": "42"}).content == "42"
    assert parse_agent_turn({"content": "plain"}).content == "plain"


def test_parse_agent_turn_openai_and_anthropic_shapes() -> None:
    # OpenAI Chat Completions dict
    openai_dict = _openai_tool_response(
        "lookup_order", {"order_id": "o-1"}, call_id="call_x"
    )
    turn = parse_agent_turn(openai_dict)
    assert turn.content is None
    assert turn.tool_calls == [
        AgentToolCall("lookup_order", {"order_id": "o-1"}, "call_x")
    ]

    # OpenAI Chat Completions object
    function = types.SimpleNamespace(
        name="lookup_order", arguments='{"order_id":"o-2"}'
    )
    tool_call = types.SimpleNamespace(id="call_obj", function=function)
    message = types.SimpleNamespace(content=None, tool_calls=[tool_call])
    openai_obj = types.SimpleNamespace(choices=[types.SimpleNamespace(message=message)])
    assert parse_agent_turn(openai_obj).tool_calls == [
        AgentToolCall("lookup_order", {"order_id": "o-2"}, "call_obj")
    ]

    # Anthropic Messages dict
    anthropic_dict = {
        "content": [
            {"type": "text", "text": "Let me check."},
            {"type": "tool_use", "id": "toolu_1", "name": "lookup", "input": {"x": 2}},
        ]
    }
    turn = parse_agent_turn(anthropic_dict)
    assert turn.content == "Let me check."
    assert turn.tool_calls == [AgentToolCall("lookup", {"x": 2}, "toolu_1")]

    # Anthropic Messages object
    text_block = types.SimpleNamespace(type="text", text="Thinking...")
    tool_block = types.SimpleNamespace(
        type="tool_use", id="toolu_2", name="lookup", input={"x": 3}
    )
    anthropic_obj = types.SimpleNamespace(content=[text_block, tool_block])
    turn = parse_agent_turn(anthropic_obj)
    assert turn.content == "Thinking..."
    assert turn.tool_calls == [AgentToolCall("lookup", {"x": 3}, "toolu_2")]

    # Bare block list
    turn = parse_agent_turn([{"type": "text", "text": "only text"}])
    assert turn.content == "only text"
    assert turn.tool_calls == []


def test_parse_agent_turn_responses_api() -> None:
    response = {
        "output": [
            {
                "type": "function_call",
                "id": "fc_1",
                "call_id": "call_r1",
                "name": "lookup",
                "arguments": '{"x": 1}',
            },
            {
                "type": "message",
                "content": [{"type": "output_text", "text": "partial"}],
            },
        ]
    }
    turn = parse_agent_turn(response)
    assert turn.tool_calls == [AgentToolCall("lookup", {"x": 1}, "call_r1")]
    assert turn.content == "partial"

    text_only = types.SimpleNamespace(
        output=[
            types.SimpleNamespace(
                type="message",
                content=[
                    types.SimpleNamespace(type="output_text", text="final answer")
                ],
            )
        ]
    )
    turn = parse_agent_turn(text_only)
    assert turn.content == "final answer"
    assert turn.tool_calls == []


def test_parse_agent_turn_rejects_malformed_responses() -> None:
    with pytest.raises(CRAWLOSException, match="returned None"):
        parse_agent_turn(None)
    with pytest.raises(CRAWLOSException, match="Cannot interpret"):
        parse_agent_turn({"unexpected": True})
    with pytest.raises(CRAWLOSException, match="Cannot interpret"):
        parse_agent_turn(123)
    with pytest.raises(CRAWLOSException, match="missing a valid name"):
        parse_agent_turn({"tool_calls": [{"arguments": {}}]})
    with pytest.raises(CRAWLOSException, match="Invalid JSON arguments"):
        parse_agent_turn({"tool_calls": [{"name": "t", "arguments": "{not json"}]})
    with pytest.raises(CRAWLOSException, match="must be a JSON object"):
        parse_agent_turn({"tool_calls": [{"name": "t", "arguments": "[1, 2]"}]})
    with pytest.raises(CRAWLOSException, match="must be a list"):
        parse_agent_turn({"tool_calls": "nope"})
    with pytest.raises(CRAWLOSException, match="empty or invalid"):
        parse_agent_turn({"choices": []})


# ---------------------------------------------------------------------------
# Sync loop
# ---------------------------------------------------------------------------


def test_run_agent_checkpoints_model_and_tools(crawlos: CRAWLOS) -> None:
    tool_calls: List[Any] = []
    model_calls: List[Dict[str, Any]] = []

    @CRAWLOS.tool(
        description="Look up an order by ID",
        parameters={
            "type": "object",
            "properties": {"order_id": {"type": "string"}},
            "required": ["order_id"],
        },
    )
    def lookup_order(order_id: str) -> Dict[str, Any]:
        tool_calls.append(("lookup_order", order_id))
        return {"order_id": order_id, "amount": 149.90}

    @CRAWLOS.tool(description="Issue a refund for an order")
    def issue_refund(order_id: str, amount: float) -> str:
        tool_calls.append(("issue_refund", order_id, amount))
        return f"refund-{order_id}"

    responses = [
        _openai_tool_response(
            "lookup_order",
            {"order_id": "order-42"},
            call_id="call_lookup",
            usage={"prompt_tokens": 50, "completion_tokens": 10},
        ),
        _openai_tool_response(
            "issue_refund",
            {"order_id": "order-42", "amount": 149.90},
            call_id="call_refund",
            usage={"prompt_tokens": 60, "completion_tokens": 10},
        ),
        _openai_text_response(
            "Refund issued: refund-order-42",
            usage={"prompt_tokens": 70, "completion_tokens": 5},
        ),
    ]

    def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        model_calls.append({"messages": list(messages), "tools": list(tools)})
        return responses[len(model_calls) - 1]

    @CRAWLOS.workflow(
        budget={"max_tool_calls": 5, "max_tokens": 1000, "max_cost_usd": 1.0}
    )
    def refund_agent(order_id: str) -> Any:
        result = CRAWLOS.run_agent(
            model,
            f"Refund order {order_id}",
            system_prompt="You are a refund agent.",
            return_transcript=True,
        )
        return result, CRAWLOS.get_budget()

    handle = CRAWLOS.start_workflow(refund_agent, "order-42")
    result, budget = handle.get_result()
    assert isinstance(result, AgentResult)
    assert result.output == "Refund issued: refund-order-42"
    assert result.steps == 3
    assert result.tool_calls == 2
    assert tool_calls == [
        ("lookup_order", "order-42"),
        ("issue_refund", "order-42", 149.9),
    ]
    assert len(model_calls) == 3
    assert [m["role"] for m in result.messages] == [
        "system",
        "user",
        "assistant",
        "tool",
        "assistant",
        "tool",
        "assistant",
    ]
    assert result.messages[0]["content"] == "You are a refund agent."
    assert result.messages[1]["content"] == "Refund order order-42"
    first_assistant = result.messages[2]
    assert first_assistant["tool_calls"][0]["id"] == "call_lookup"
    assert first_assistant["tool_calls"][0]["function"]["name"] == "lookup_order"
    assert json.loads(first_assistant["tool_calls"][0]["function"]["arguments"]) == {
        "order_id": "order-42"
    }
    assert result.messages[3]["tool_call_id"] == "call_lookup"
    assert result.messages[3]["name"] == "lookup_order"
    assert json.loads(result.messages[3]["content"]) == {
        "order_id": "order-42",
        "amount": 149.9,
    }
    # The model saw the system/user messages first, then the growing transcript.
    assert [m["role"] for m in model_calls[0]["messages"]] == ["system", "user"]
    assert [m["role"] for m in model_calls[2]["messages"]] == [
        "system",
        "user",
        "assistant",
        "tool",
        "assistant",
        "tool",
    ]
    assert [t["function"]["name"] for t in model_calls[0]["tools"]] == [
        "issue_refund",
        "lookup_order",
    ]

    assert budget["usage"] == {"tokens": 205, "cost_usd": 0.0, "tool_calls": 2}
    assert budget["exceeded"] is None

    # Replaying the persisted run reuses the checkpointed model responses and
    # tool results: neither the model nor the tools run again.
    replayed, replayed_budget = reexecute_workflow_by_id(
        crawlos, handle.workflow_id
    ).get_result()
    assert replayed.output == "Refund issued: refund-order-42"
    assert replayed.steps == 3
    assert replayed.tool_calls == 2
    assert replayed_budget["usage"] == {
        "tokens": 205,
        "cost_usd": 0.0,
        "tool_calls": 2,
    }
    assert len(model_calls) == 3
    assert tool_calls == [
        ("lookup_order", "order-42"),
        ("issue_refund", "order-42", 149.9),
    ]


def test_run_agent_tool_subset_and_anthropic_style(crawlos: CRAWLOS) -> None:
    calls: List[str] = []

    @CRAWLOS.tool(description="Tool A")
    def tool_a() -> str:
        calls.append("a")
        return "a"

    @CRAWLOS.tool(description="Tool B")
    def tool_b(x: int) -> str:
        calls.append(f"b:{x}")
        return f"b-{x}"

    seen_schemas: List[List[Dict[str, Any]]] = []
    responses = [
        {
            "content": [
                {"type": "text", "text": "Checking."},
                {
                    "type": "tool_use",
                    "id": "toolu_1",
                    "name": "tool_b",
                    "input": {"x": 7},
                },
            ],
            "usage": {"input_tokens": 20, "output_tokens": 5},
        },
        {
            "content": [{"type": "text", "text": "All done."}],
            "usage": {"input_tokens": 25, "output_tokens": 5},
        },
    ]

    def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        seen_schemas.append(tools)
        return responses[len(seen_schemas) - 1]

    @CRAWLOS.workflow(budget={"max_tool_calls": 3, "max_tokens": 1000})
    def run() -> Any:
        result = CRAWLOS.run_agent(
            model,
            "Use tool B",
            tools=["tool_b"],
            tool_style="anthropic",
            return_transcript=True,
        )
        return result, CRAWLOS.get_budget()

    result, budget = CRAWLOS.start_workflow(run).get_result()
    assert result.output == "All done."
    assert calls == ["b:7"]
    assert [s["name"] for s in seen_schemas[0]] == ["tool_b"]
    assert seen_schemas[0][0]["input_schema"] == {
        "type": "object",
        "properties": {},
        "additionalProperties": True,
    }
    # The text block from the tool-calling turn is kept on the assistant message.
    assert result.messages[1]["content"] == "Checking."
    assert result.messages[1]["tool_calls"][0]["id"] == "toolu_1"
    assert budget["usage"] == {"tokens": 55, "cost_usd": 0.0, "tool_calls": 1}


def test_run_agent_normalized_dicts_and_generated_call_ids(crawlos: CRAWLOS) -> None:
    @CRAWLOS.tool()
    def echo(text: str) -> str:
        return text.upper()

    responses = [
        {"tool_calls": [{"name": "echo", "arguments": '{"text": "hi"}'}]},
        {"tool_calls": [{"name": "echo", "arguments": {"text": "again"}}]},
        {"final": "done"},
    ]

    def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        return responses.pop(0)

    @CRAWLOS.workflow()
    def run() -> Any:
        return CRAWLOS.run_agent(model, "go", return_transcript=True)

    result = CRAWLOS.start_workflow(run).get_result()
    assert result.output == "done"
    assert result.steps == 3
    assert result.tool_calls == 2
    # Deterministic fallback ids when the model does not supply them.
    assert result.messages[1]["tool_calls"][0]["id"] == "agent-call-0-0"
    assert result.messages[3]["tool_calls"][0]["id"] == "agent-call-1-0"
    assert json.loads(result.messages[2]["content"]) == "HI"
    assert json.loads(result.messages[4]["content"]) == "AGAIN"


def test_run_agent_tool_error_returned_to_model(crawlos: CRAWLOS) -> None:
    attempts: List[str] = []

    @CRAWLOS.tool()
    def boom() -> str:
        attempts.append("boom")
        raise ValueError("kaboom")

    responses = [
        {"tool_calls": [{"name": "boom", "arguments": {}}]},
        {"tool_calls": [{"name": "unknown_tool", "arguments": {}}]},
        {"final": "recovered"},
    ]

    def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        return responses.pop(0)

    @CRAWLOS.workflow()
    def run() -> Any:
        return CRAWLOS.run_agent(model, "go", return_transcript=True)

    result = CRAWLOS.start_workflow(run).get_result()
    assert result.output == "recovered"
    assert attempts == ["boom"]
    tool_messages = [m for m in result.messages if m["role"] == "tool"]
    assert len(tool_messages) == 2
    assert "ValueError: kaboom" in tool_messages[0]["content"]
    assert "Unknown tool 'unknown_tool'" in tool_messages[1]["content"]
    assert result.tool_calls == 1


def test_run_agent_tool_error_raise_mode(crawlos: CRAWLOS) -> None:
    @CRAWLOS.tool()
    def boom() -> str:
        raise ValueError("kaboom")

    def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        return {"tool_calls": [{"name": "boom", "arguments": {}}]}

    @CRAWLOS.workflow()
    def run() -> Any:
        return CRAWLOS.run_agent(model, "go", on_tool_error="raise")

    with pytest.raises(ValueError, match="kaboom"):
        CRAWLOS.start_workflow(run).get_result()

    def unknown_model(
        messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]
    ) -> Any:
        return {"tool_calls": [{"name": "nope", "arguments": {}}]}

    @CRAWLOS.workflow()
    def run_unknown() -> Any:
        return CRAWLOS.run_agent(unknown_model, "go", on_tool_error="raise")

    with pytest.raises(CRAWLOSException, match="Unknown tool 'nope'"):
        CRAWLOS.start_workflow(run_unknown).get_result()


def test_run_agent_budget_exceeded_is_not_swallowed(crawlos: CRAWLOS) -> None:
    calls: List[int] = []

    @CRAWLOS.tool()
    def charge(amount: int) -> str:
        calls.append(amount)
        return f"charged-{amount}"

    def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        return {
            "tool_calls": [{"name": "charge", "arguments": {"amount": len(calls) + 1}}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1},
        }

    @CRAWLOS.workflow(budget={"max_tool_calls": 1})
    def run() -> Any:
        return CRAWLOS.run_agent(model, "go")

    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        CRAWLOS.start_workflow(run).get_result()
    assert exc_info.value.limit_name == "max_tool_calls"
    assert calls == [1]


def test_run_agent_llm_usage_budget_exceeded(crawlos: CRAWLOS) -> None:
    @CRAWLOS.tool()
    def noop() -> str:
        return "ok"

    def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        return _openai_text_response(
            "hi", usage={"prompt_tokens": 80, "completion_tokens": 30}
        )

    @CRAWLOS.workflow(budget={"max_tokens": 50})
    def run() -> Any:
        return CRAWLOS.run_agent(model, "go")

    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        CRAWLOS.start_workflow(run).get_result()
    assert exc_info.value.limit_name == "max_tokens"


def test_run_agent_max_steps_and_validation(crawlos: CRAWLOS) -> None:
    calls: List[str] = []

    @CRAWLOS.tool()
    def ping() -> str:
        calls.append("ping")
        return "pong"

    def looping_model(
        messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]
    ) -> Any:
        return {"tool_calls": [{"name": "ping", "arguments": {}}]}

    @CRAWLOS.workflow()
    def run() -> Any:
        return CRAWLOS.run_agent(looping_model, "go", max_steps=2)

    with pytest.raises(CRAWLOSException, match="max_steps=2"):
        CRAWLOS.start_workflow(run).get_result()
    # The tool call requested on the last allowed turn is not executed.
    assert calls == ["ping"]

    @CRAWLOS.workflow()
    def bad_tools() -> Any:
        return CRAWLOS.run_agent(looping_model, "go", tools=["missing"])

    with pytest.raises(CRAWLOSException, match="Unknown tool 'missing'"):
        CRAWLOS.start_workflow(bad_tools).get_result()

    @CRAWLOS.workflow()
    def bad_approve() -> Any:
        return CRAWLOS.run_agent(
            looping_model, "go", tools=["ping"], approve_tools=["other"]
        )

    with pytest.raises(CRAWLOSException, match="approve_tools contains 'other'"):
        CRAWLOS.start_workflow(bad_approve).get_result()

    invalid_calls: List[Any] = [
        (123, "prompt must be a string", {}),
        ("go", "max_steps", {"max_steps": 0}),
        ("go", "parallel_tool_calls", {"parallel_tool_calls": "yes"}),
        ("go", "on_tool_error", {"on_tool_error": "ignore"}),
        ("go", "tool schema style", {"tool_style": "xml"}),
        ("go", "not a string", {"tools": "ping"}),
        ("go", "not a string", {"approve_tools": "ping"}),
        ("go", "max_tool_result_chars", {"max_tool_result_chars": 0}),
        ("go", "approval_timeout_seconds", {"approval_timeout_seconds": 0}),
    ]
    for prompt_value, match, kwargs in invalid_calls:
        with pytest.raises(CRAWLOSException, match=match):
            CRAWLOS.run_agent(looping_model, prompt_value, **kwargs)

    with pytest.raises(CRAWLOSException, match="within a workflow"):
        CRAWLOS.run_agent(looping_model, "go")


def test_run_agent_truncates_tool_results_and_isolates_step_names(
    crawlos: CRAWLOS,
) -> None:
    @CRAWLOS.tool()
    def big() -> str:
        return "x" * 100

    turns = [
        {"tool_calls": [{"name": "big", "arguments": {}}]},
        {"final": "first"},
        {"final": "second"},
    ]

    def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        return turns.pop(0)

    @CRAWLOS.workflow()
    def run() -> Any:
        first = CRAWLOS.run_agent(
            model,
            "one",
            step_name="first",
            max_tool_result_chars=10,
            return_transcript=True,
        )
        second = CRAWLOS.run_agent(model, "two", step_name="second")
        return first, second

    first, second = CRAWLOS.start_workflow(run).get_result()
    assert first.output == "first"
    assert second == "second"
    tool_message = next(m for m in first.messages if m["role"] == "tool")
    assert tool_message["content"].startswith('"xxxxxxxxx')
    assert tool_message["content"].endswith("... [truncated]")


# ---------------------------------------------------------------------------
# Approvals
# ---------------------------------------------------------------------------


def test_run_agent_approval_reject_and_approve(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    executed: List[str] = []

    @CRAWLOS.tool()
    def delete_file(path: str) -> str:
        executed.append(path)
        return f"deleted {path}"

    topic = "agent.tool.delete_file.0.0"

    def wait_pending(workflow_id: str) -> Dict[str, Any]:
        def check() -> Dict[str, Any]:
            approval = client.get_approval(workflow_id, topic)
            if approval is None or approval.get("status") != "pending":
                raise AssertionError(f"not pending: {approval}")
            return approval

        return retry_until_success(check, interval=0.02, max_attempts=200)

    responses: List[Any] = [
        {"tool_calls": [{"name": "delete_file", "arguments": {"path": "/tmp/a"}}]},
        {"final": "ok after rejection"},
    ]

    def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        return responses.pop(0)

    @CRAWLOS.workflow()
    def run() -> Any:
        return CRAWLOS.run_agent(
            model,
            "delete /tmp/a",
            tools=["delete_file"],
            approve_tools=["delete_file"],
            approval_timeout_seconds=10,
            return_transcript=True,
        )

    # Rejection: the tool never runs and the model is told so.
    handle = CRAWLOS.start_workflow(run)
    pending = wait_pending(handle.workflow_id)
    assert pending["details"]["tool"] == "delete_file"
    assert pending["details"]["arguments"] == {"path": "/tmp/a"}
    assert "delete_file" in pending["prompt"]
    client.reject(handle.workflow_id, topic, approver="joao", note="no")
    result = handle.get_result()
    assert result.output == "ok after rejection"
    assert executed == []
    tool_message = next(m for m in result.messages if m["role"] == "tool")
    assert "rejected by the approver" in tool_message["content"]
    approvals = client.list_approvals(handle.workflow_id)
    assert len(approvals) == 1
    assert approvals[0]["status"] == "rejected"
    assert approvals[0]["approver"] == "joao"

    # Approval: the tool runs exactly once.
    responses = [
        {"tool_calls": [{"name": "delete_file", "arguments": {"path": "/tmp/b"}}]},
        {"final": "ok after approval"},
    ]
    handle = CRAWLOS.start_workflow(run)
    wait_pending(handle.workflow_id)
    client.approve(handle.workflow_id, topic, approver="maria", note="go")
    result = handle.get_result()
    assert result.output == "ok after approval"
    assert executed == ["/tmp/b"]
    tool_message = next(m for m in result.messages if m["role"] == "tool")
    assert json.loads(tool_message["content"]) == "deleted /tmp/b"


# ---------------------------------------------------------------------------
# Async loop
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_run_agent_async_loop(crawlos: CRAWLOS, client: CRAWLOSClient) -> None:
    calls: List[str] = []

    @CRAWLOS.tool()
    async def fetch(item: str) -> Dict[str, Any]:
        await asyncio.sleep(0)
        calls.append(item)
        return {"item": item, "qty": 2}

    responses = [
        {
            "tool_calls": [{"name": "fetch", "arguments": {"item": "widget"}}],
            "usage": {"prompt_tokens": 30, "completion_tokens": 10},
        },
        {
            "final": "ordered 2 widgets",
            "usage": {"prompt_tokens": 10, "completion_tokens": 5},
        },
    ]

    async def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        await asyncio.sleep(0)
        return responses.pop(0)

    @CRAWLOS.workflow(budget={"max_tool_calls": 3, "max_tokens": 1000})
    async def run() -> Any:
        result = await CRAWLOS.run_agent_async(
            model, "order widgets", return_transcript=True
        )
        return result, await CRAWLOS.get_budget_async()

    handle = await CRAWLOS.start_workflow_async(run)
    result, budget = await handle.get_result()
    assert result.output == "ordered 2 widgets"
    assert result.steps == 2
    assert result.tool_calls == 1
    assert calls == ["widget"]
    assert budget["usage"] == {"tokens": 55, "cost_usd": 0.0, "tool_calls": 1}
    assert budget["limits"]["max_tool_calls"] == 3
    assert budget["limits"]["max_tokens"] == 1000
    assert budget["exceeded"] is None


@pytest.mark.asyncio
async def test_run_agent_async_approval(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    executed: List[str] = []

    @CRAWLOS.tool()
    async def deploy(env: str) -> str:
        executed.append(env)
        return f"deployed {env}"

    topic = "agent.tool.deploy.0.0"
    responses: List[Any] = [
        {"tool_calls": [{"name": "deploy", "arguments": {"env": "prod"}}]},
        {"final": "deployed"},
    ]

    async def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        return responses.pop(0)

    @CRAWLOS.workflow()
    async def run() -> Any:
        return await CRAWLOS.run_agent_async(
            model,
            "deploy to prod",
            tools=["deploy"],
            approve_tools=["deploy"],
            approval_timeout_seconds=10,
        )

    def wait_for_pending(workflow_id: str) -> None:
        def check() -> bool:
            approval = client.get_approval(workflow_id, topic)
            if approval is None or approval.get("status") != "pending":
                raise AssertionError(f"not pending: {approval}")
            return True

        retry_until_success(check, interval=0.02, max_attempts=200)

    handle = await CRAWLOS.start_workflow_async(run)
    await asyncio.to_thread(wait_for_pending, handle.workflow_id)
    client.approve(handle.workflow_id, topic, approver="joao")
    assert await handle.get_result() == "deployed"
    assert executed == ["prod"]


# ---------------------------------------------------------------------------
# Parallel tool calls
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_run_agent_async_parallel_tool_calls(crawlos: CRAWLOS) -> None:
    started = {"left": asyncio.Event(), "right": asyncio.Event()}
    calls: List[str] = []

    @CRAWLOS.tool()
    async def left(value: str) -> str:
        calls.append(f"left:{value}")
        started["left"].set()
        await asyncio.wait_for(started["right"].wait(), timeout=2)
        return f"L:{value}"

    @CRAWLOS.tool()
    async def right(value: str) -> str:
        calls.append(f"right:{value}")
        started["right"].set()
        await asyncio.wait_for(started["left"].wait(), timeout=2)
        return f"R:{value}"

    responses: List[Any] = [
        {
            "tool_calls": [
                {"name": "left", "arguments": {"value": "a"}, "id": "call_l"},
                {"name": "right", "arguments": {"value": "b"}, "id": "call_r"},
            ],
            "usage": {"prompt_tokens": 20, "completion_tokens": 5},
        },
        {
            "final": "both done",
            "usage": {"prompt_tokens": 10, "completion_tokens": 2},
        },
    ]

    async def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        return responses.pop(0)

    @CRAWLOS.workflow(budget={"max_tool_calls": 4, "max_tokens": 1000})
    async def run() -> Any:
        result = await CRAWLOS.run_agent_async(
            model,
            "run both",
            tools=["left", "right"],
            parallel_tool_calls=True,
            return_transcript=True,
        )
        return result, await CRAWLOS.get_budget_async()

    handle = await CRAWLOS.start_workflow_async(run)
    result, budget = await handle.get_result()
    assert result.output == "both done"
    assert result.steps == 2
    assert result.tool_calls == 2
    # Both tools ran concurrently: each awaited the other's event, which would
    # time out if they had been executed sequentially.
    assert sorted(calls) == ["left:a", "right:b"]
    tool_messages = [m for m in result.messages if m["role"] == "tool"]
    assert [m["tool_call_id"] for m in tool_messages] == ["call_l", "call_r"]
    assert [json.loads(m["content"]) for m in tool_messages] == ["L:a", "R:b"]
    assert budget["usage"] == {"tokens": 37, "cost_usd": 0.0, "tool_calls": 2}

    # Replaying the persisted run returns the same result without running the
    # model or the tools again.
    replayed_handle = reexecute_workflow_by_id(crawlos, handle.workflow_id)
    replayed, replayed_budget = replayed_handle.get_result()
    assert replayed.output == "both done"
    assert replayed.tool_calls == 2
    assert sorted(calls) == ["left:a", "right:b"]
    assert replayed_budget["usage"] == {
        "tokens": 37,
        "cost_usd": 0.0,
        "tool_calls": 2,
    }


@pytest.mark.asyncio
async def test_run_agent_async_parallel_tool_calls_step_ids_are_replay_stable(
    crawlos: CRAWLOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Parallel tool calls with a budget must reserve the same step IDs on
    replay, even when the budget-charge threads finish in the opposite order."""
    import crawlos._agent as agent_module

    real_charge = agent_module._record_budget_usage_in_thread
    state = {"calls": 0, "delay_on": 0}

    def delayed_charge(
        ctx: Any, budget_id: str, delta: Dict[str, Any], now_ms: int
    ) -> Dict[str, Any]:
        state["calls"] += 1
        if state["calls"] == state["delay_on"]:
            time.sleep(0.5)
        return real_charge(ctx, budget_id, delta, now_ms)

    monkeypatch.setattr(agent_module, "_record_budget_usage_in_thread", delayed_charge)

    @CRAWLOS.tool()
    async def left() -> str:
        return "L"

    @CRAWLOS.tool()
    async def right() -> str:
        return "R"

    def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        usage = {"prompt_tokens": 1, "completion_tokens": 1}
        if any(m["role"] == "tool" for m in messages):
            return {"final": "done", "usage": usage}
        return {
            "tool_calls": [
                {"name": "left", "arguments": {}, "id": "call_l"},
                {"name": "right", "arguments": {}, "id": "call_r"},
            ],
            "usage": usage,
        }

    @CRAWLOS.workflow(budget={"max_tool_calls": 10})
    async def run() -> Any:
        return await CRAWLOS.run_agent_async(
            model,
            "go",
            tools=["left", "right"],
            parallel_tool_calls=True,
            return_transcript=True,
        )

    async def tool_steps(workflow_id: str) -> List[Tuple[int, str]]:
        steps = await CRAWLOS.list_workflow_steps_async(workflow_id)
        return [
            (step["function_id"], step["function_name"].rsplit(".", 1)[-1])
            for step in steps
            if step["function_name"].endswith(("left", "right"))
        ]

    # Charge call #2 is left's (after the first LLM usage charge), so delaying
    # it lets right's charge thread finish first, as on a recovery with
    # different thread timing.
    state["calls"], state["delay_on"] = 0, 2
    handle_a = await CRAWLOS.start_workflow_async(run)
    result_a = await handle_a.get_result()
    state["calls"], state["delay_on"] = 0, 3
    handle_b = await CRAWLOS.start_workflow_async(run)
    await handle_b.get_result()
    assert result_a.output == "done"
    steps_a = await tool_steps(handle_a.workflow_id)
    assert [name for _, name in steps_a] == ["left", "right"]
    assert await tool_steps(handle_b.workflow_id) == steps_a

    # Replaying the first run with the opposite thread timing still finds each
    # tool's recorded result at its recorded step ID.
    state["calls"], state["delay_on"] = 0, 3
    replayed = reexecute_workflow_by_id(crawlos, handle_a.workflow_id)
    result = replayed.get_result()
    assert result.output == "done"
    assert await tool_steps(handle_a.workflow_id) == steps_a
    assert [
        json.loads(m["content"]) for m in result.messages if m["role"] == "tool"
    ] == ["L", "R"]


@pytest.mark.asyncio
async def test_run_agent_async_replay_step_mismatch_fails_the_workflow(
    crawlos: CRAWLOS,
) -> None:
    """A replay step-ID mismatch is an engine error: it must fail the workflow,
    not be fed back to the model as a tool result."""

    @CRAWLOS.tool()
    async def lookup() -> str:
        return "value"

    def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        if any(m["role"] == "tool" for m in messages):
            return {"final": "done"}
        return {"tool_calls": [{"name": "lookup", "arguments": {}, "id": "call_1"}]}

    @CRAWLOS.workflow()
    async def run() -> Any:
        return await CRAWLOS.run_agent_async(model, "go", tools=["lookup"])

    handle = await CRAWLOS.start_workflow_async(run)
    assert await handle.get_result() == "done"

    steps = await CRAWLOS.list_workflow_steps_async(handle.workflow_id)
    tool_step = next(s for s in steps if s["function_name"].endswith("lookup"))
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.update(SystemSchema.operation_outputs)
            .where(
                SystemSchema.operation_outputs.c.workflow_uuid == handle.workflow_id,
                SystemSchema.operation_outputs.c.function_id
                == tool_step["function_id"],
            )
            .values(function_name="something_else")
        )

    replayed = reexecute_workflow_by_id(crawlos, handle.workflow_id)
    with pytest.raises(CRAWLOSUnexpectedStepError, match="something_else"):
        replayed.get_result()


@pytest.mark.asyncio
async def test_tool_error_policy_propagates_engine_errors_only() -> None:
    """Engine errors (step mismatch, authorization) always propagate; ordinary
    tool-body exceptions are returned to the model when on_tool_error="return"."""
    from crawlos._agent_loop import _execute_tool_sync, _run_tool_async
    from crawlos._error import CRAWLOSNotAuthorizedError

    class _EngineFailure:
        @staticmethod
        def call_tool(name: str, arguments: Dict[str, Any]) -> Any:
            raise CRAWLOSUnexpectedStepError("wf", 2, name, "other")

        @staticmethod
        async def call_tool_async(name: str, arguments: Dict[str, Any]) -> Any:
            raise CRAWLOSUnexpectedStepError("wf", 2, name, "other")

    class _Unauthorized:
        @staticmethod
        def call_tool(name: str, arguments: Dict[str, Any]) -> Any:
            raise CRAWLOSNotAuthorizedError("no role")

        @staticmethod
        async def call_tool_async(name: str, arguments: Dict[str, Any]) -> Any:
            raise CRAWLOSNotAuthorizedError("no role")

    class _ToolFailure:
        @staticmethod
        def call_tool(name: str, arguments: Dict[str, Any]) -> Any:
            raise ValueError("bad input")

        @staticmethod
        async def call_tool_async(name: str, arguments: Dict[str, Any]) -> Any:
            raise ValueError("bad input")

    call = AgentToolCall(name="lookup", arguments={})
    options: Dict[str, Any] = dict(
        step=0,
        index=0,
        step_name="agent",
        selected=["lookup"],
        exposed={"lookup"},
        approve=set(),
        approval_timeout_seconds=1.0,
        approval_on_timeout="deny",
        on_tool_error="return",
        max_tool_result_chars=None,
    )
    engine_errors = (CRAWLOSUnexpectedStepError, CRAWLOSNotAuthorizedError)
    for failing_cls in (_EngineFailure, _Unauthorized):
        with pytest.raises(engine_errors):
            _execute_tool_sync(failing_cls, call, "call_1", **options)
        with pytest.raises(engine_errors):
            await _run_tool_async(
                failing_cls,
                call,
                on_tool_error="return",
                max_tool_result_chars=None,
            )

    content, executed = _execute_tool_sync(_ToolFailure, call, "call_1", **options)
    assert executed and "bad input" in content
    async_content, async_executed = await _run_tool_async(
        _ToolFailure, call, on_tool_error="return", max_tool_result_chars=None
    )
    assert async_executed and "bad input" in async_content


@pytest.mark.asyncio
async def test_run_agent_async_parallel_approval_and_rejection(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    executed: List[str] = []

    @CRAWLOS.tool()
    async def read_item(name: str) -> str:
        executed.append(f"read:{name}")
        return f"read {name}"

    @CRAWLOS.tool()
    async def delete_item(name: str) -> str:
        executed.append(f"delete:{name}")
        return f"deleted {name}"

    topic = "agent.tool.delete_item.0.1"
    responses: List[Any] = [
        {
            "tool_calls": [
                {"name": "read_item", "arguments": {"name": "a"}, "id": "call_1"},
                {"name": "delete_item", "arguments": {"name": "b"}, "id": "call_2"},
            ]
        },
        {"final": "finished"},
    ]

    async def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        return responses.pop(0)

    @CRAWLOS.workflow()
    async def run() -> Any:
        return await CRAWLOS.run_agent_async(
            model,
            "read and delete",
            tools=["read_item", "delete_item"],
            parallel_tool_calls=True,
            approve_tools=["delete_item"],
            approval_timeout_seconds=10,
            return_transcript=True,
        )

    def wait_for_pending(workflow_id: str) -> None:
        def check() -> bool:
            approval = client.get_approval(workflow_id, topic)
            if approval is None or approval.get("status") != "pending":
                raise AssertionError(f"not pending: {approval}")
            return True

        retry_until_success(check, interval=0.02, max_attempts=200)

    handle = await CRAWLOS.start_workflow_async(run)
    await asyncio.to_thread(wait_for_pending, handle.workflow_id)
    client.reject(handle.workflow_id, topic, approver="joao", note="no")
    result = await handle.get_result()
    assert result.output == "finished"
    assert result.tool_calls == 1
    assert executed == ["read:a"]
    tool_messages = [m for m in result.messages if m["role"] == "tool"]
    assert [m["tool_call_id"] for m in tool_messages] == ["call_1", "call_2"]
    assert json.loads(tool_messages[0]["content"]) == "read a"
    assert "rejected by the approver" in tool_messages[1]["content"]


def test_run_agent_sync_parallel_flag_still_runs_sequentially(
    crawlos: CRAWLOS,
) -> None:
    calls: List[str] = []

    @CRAWLOS.tool()
    def first(value: str) -> str:
        calls.append(f"first:{value}")
        return f"1:{value}"

    @CRAWLOS.tool()
    def second(value: str) -> str:
        calls.append(f"second:{value}")
        return f"2:{value}"

    responses: List[Any] = [
        {
            "tool_calls": [
                {"name": "first", "arguments": {"value": "a"}, "id": "c1"},
                {"name": "second", "arguments": {"value": "b"}, "id": "c2"},
            ]
        },
        {"final": "done"},
    ]

    def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        return responses.pop(0)

    @CRAWLOS.workflow()
    def run() -> Any:
        return CRAWLOS.run_agent(
            model,
            "go",
            tools=["first", "second"],
            parallel_tool_calls=True,
            return_transcript=True,
        )

    result = CRAWLOS.start_workflow(run).get_result()
    assert result.output == "done"
    assert result.tool_calls == 2
    assert calls == ["first:a", "second:b"]
    tool_messages = [m for m in result.messages if m["role"] == "tool"]
    assert [m["tool_call_id"] for m in tool_messages] == ["c1", "c2"]


# ---------------------------------------------------------------------------
# Multi-turn conversations (history)
# ---------------------------------------------------------------------------


def test_run_agent_history_continues_conversation(crawlos: CRAWLOS) -> None:
    seen: List[List[Dict[str, Any]]] = []

    def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        seen.append([dict(message) for message in messages])
        last = messages[-1]["content"]
        if last == "Hi, I'm Ana":
            return "Hello Ana"
        return f"You said: {last}"

    @CRAWLOS.workflow()
    def chat(history: Any, message: str) -> Any:
        return CRAWLOS.run_agent(
            model,
            message,
            system_prompt="You are helpful.",
            history=history,
            return_transcript=True,
        )

    first = CRAWLOS.start_workflow(chat, None, "Hi, I'm Ana").get_result()
    assert first.output == "Hello Ana"
    assert [m["role"] for m in first.messages] == ["system", "user", "assistant"]

    history_copy = json.loads(json.dumps(first.messages))
    second = CRAWLOS.start_workflow(chat, history_copy, "What's my name?").get_result()
    assert second.output == "You said: What's my name?"
    assert [m["role"] for m in second.messages] == [
        "system",
        "user",
        "assistant",
        "user",
        "assistant",
    ]
    assert second.messages[0] == {"role": "system", "content": "You are helpful."}
    assert second.messages[1]["content"] == "Hi, I'm Ana"
    assert second.messages[2] == {"role": "assistant", "content": "Hello Ana"}
    assert second.messages[3]["content"] == "What's my name?"
    # The model saw the prior turns plus the new user message.
    assert seen[-1] == second.messages[:4]
    # Neither the caller's history nor the first transcript was mutated.
    assert history_copy == json.loads(json.dumps(first.messages))
    assert len(history_copy) == 3
    assert len(first.messages) == 3


def test_run_agent_history_keeps_tool_call_ids_unique(crawlos: CRAWLOS) -> None:
    executed: List[str] = []
    turns: List[Any] = [
        {"tool_calls": [{"name": "remember", "arguments": {"value": "blue"}}]},
        {"final": "noted"},
        {"tool_calls": [{"name": "remember", "arguments": {"value": "blue"}}]},
        {"final": "still blue"},
    ]

    @CRAWLOS.tool()
    def remember(value: str) -> str:
        executed.append(value)
        return f"stored {value}"

    def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        return turns.pop(0)

    @CRAWLOS.workflow()
    def chat(history: Any, message: str) -> Any:
        return CRAWLOS.run_agent(
            model,
            message,
            history=history,
            tools=["remember"],
            return_transcript=True,
        )

    # Both turns use the default step_name "agent", so generated call ids would
    # collide unless they are kept unique across the conversation.
    first = CRAWLOS.start_workflow(chat, None, "remember blue").get_result()
    second = CRAWLOS.start_workflow(
        chat, json.loads(json.dumps(first.messages)), "what is my colour?"
    ).get_result()

    assert first.output == "noted"
    assert second.output == "still blue"
    call_ids = [
        call["id"]
        for message in second.messages
        for call in message.get("tool_calls", [])
    ]
    assert call_ids == ["agent-call-0-0", "agent-call-0-0-1"]
    assert len(set(call_ids)) == 2
    tool_messages = [m for m in second.messages if m["role"] == "tool"]
    assert [m["tool_call_id"] for m in tool_messages] == call_ids
    assert executed == ["blue", "blue"]


def test_run_agent_history_system_prompt_handling(crawlos: CRAWLOS) -> None:
    seen: List[List[Dict[str, Any]]] = []

    def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        seen.append([dict(message) for message in messages])
        return "ok"

    @CRAWLOS.workflow()
    def chat(history: Any, message: str, system_prompt: Any) -> Any:
        return CRAWLOS.run_agent(
            model,
            message,
            system_prompt=system_prompt,
            history=history,
            return_transcript=True,
        )

    first = CRAWLOS.start_workflow(chat, None, "hi", "You are A.").get_result()
    assert [m["role"] for m in first.messages] == ["system", "user", "assistant"]
    history = json.loads(json.dumps(first.messages))

    # A given system_prompt replaces the leading system message in history.
    second = CRAWLOS.start_workflow(chat, history, "again", "You are B.").get_result()
    assert [m for m in second.messages if m["role"] == "system"] == [
        {"role": "system", "content": "You are B."}
    ]
    assert [m["role"] for m in second.messages] == [
        "system",
        "user",
        "assistant",
        "user",
        "assistant",
    ]
    assert seen[-1][0] == {"role": "system", "content": "You are B."}

    # Without system_prompt, history's leading system message is kept.
    third = CRAWLOS.start_workflow(chat, history, "again", None).get_result()
    assert [m for m in third.messages if m["role"] == "system"] == [
        {"role": "system", "content": "You are A."}
    ]
    assert [m["role"] for m in third.messages] == [
        "system",
        "user",
        "assistant",
        "user",
        "assistant",
    ]


def test_run_agent_history_normalizes_tool_calls(crawlos: CRAWLOS) -> None:
    seen: List[List[Dict[str, Any]]] = []

    def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        seen.append(json.loads(json.dumps(messages)))
        return "done"

    history: List[Dict[str, Any]] = [
        {"role": "user", "content": "remember blue"},
        {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {"id": "c1", "name": "remember", "arguments": {"value": "blue"}}
            ],
        },
        {
            "role": "tool",
            "tool_call_id": "c1",
            "name": "remember",
            "content": '"stored blue"',
        },
    ]

    @CRAWLOS.workflow()
    def chat() -> Any:
        return CRAWLOS.run_agent(
            model,
            "what is my colour?",
            history=history,
            return_transcript=True,
        )

    result = CRAWLOS.start_workflow(chat).get_result()
    assert result.output == "done"
    assert seen[0][1] == {
        "role": "assistant",
        "content": None,
        "tool_calls": [
            {
                "id": "c1",
                "type": "function",
                "function": {"name": "remember", "arguments": '{"value": "blue"}'},
            }
        ],
    }
    assert seen[0][2] == {
        "role": "tool",
        "tool_call_id": "c1",
        "content": '"stored blue"',
        "name": "remember",
    }
    assert [m["role"] for m in result.messages] == [
        "user",
        "assistant",
        "tool",
        "user",
        "assistant",
    ]


def test_run_agent_history_validation(crawlos: CRAWLOS) -> None:
    def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        return "ok"

    assistant_call = {
        "role": "assistant",
        "content": None,
        "tool_calls": [
            {
                "id": "c1",
                "type": "function",
                "function": {"name": "ping", "arguments": "{}"},
            }
        ],
    }
    tool_result = {"role": "tool", "tool_call_id": "c1", "content": "pong"}

    cases: List[Tuple[str, Dict[str, Any]]] = [
        ("history must be an iterable of message mappings", {"history": "nope"}),
        ("history must be an iterable of message mappings", {"history": 5}),
        (r"history\[0\] must be a message mapping", {"history": [42]}),
        ("invalid role", {"history": [{"role": "wizard", "content": "x"}]}),
        ("content must be a string", {"history": [{"role": "user"}]}),
        (
            "content must be a string",
            {
                "history": [
                    {
                        "role": "user",
                        "content": [{"type": "text", "text": "hi"}],
                    }
                ]
            },
        ),
        (
            "content must be a string",
            {
                "history": [
                    {
                        "role": "assistant",
                        "content": [{"type": "text", "text": "hi"}],
                    }
                ]
            },
        ),
        (
            "content must be a string",
            {
                "history": [
                    assistant_call,
                    {
                        "role": "tool",
                        "tool_call_id": "c1",
                        "content": [{"type": "text", "text": "pong"}],
                    },
                ]
            },
        ),
        (
            "must include 'content' or 'tool_calls'",
            {"history": [{"role": "assistant"}]},
        ),
        (
            "does not match a pending assistant tool call",
            {"history": [{"role": "tool", "tool_call_id": "c1", "content": "x"}]},
        ),
        ("unresolved tool call", {"history": [assistant_call]}),
        (
            "appears before the tool result",
            {"history": [assistant_call, {"role": "user", "content": "hi"}]},
        ),
        (
            "only supported as the first message",
            {
                "history": [
                    {"role": "user", "content": "hi"},
                    {"role": "system", "content": "s"},
                ]
            },
        ),
        (
            "reuses tool call id",
            {"history": [assistant_call, tool_result, assistant_call, tool_result]},
        ),
        (
            "must have a non-empty string 'id'",
            {
                "history": [
                    {
                        "role": "assistant",
                        "content": None,
                        "tool_calls": [
                            {
                                "type": "function",
                                "function": {"name": "ping", "arguments": "{}"},
                            }
                        ],
                    }
                ]
            },
        ),
        (
            "Invalid JSON arguments",
            {
                "history": [
                    {
                        "role": "assistant",
                        "content": None,
                        "tool_calls": [
                            {
                                "id": "c1",
                                "type": "function",
                                "function": {"name": "ping", "arguments": "{bad"},
                            }
                        ],
                    }
                ]
            },
        ),
    ]
    for match, kwargs in cases:
        with pytest.raises(CRAWLOSException, match=match):
            CRAWLOS.run_agent(model, "go", **kwargs)


@pytest.mark.asyncio
async def test_run_agent_async_history_and_replay(crawlos: CRAWLOS) -> None:
    model_calls: List[str] = []
    tool_calls: List[str] = []
    turns: List[Any] = [
        {
            "tool_calls": [
                {
                    "name": "recall",
                    "arguments": {"key": "colour"},
                    "id": "call_recall",
                }
            ]
        },
        {"final": "Your colour is blue."},
        {"final": "Still blue."},
    ]

    @CRAWLOS.tool()
    async def recall(key: str) -> str:
        tool_calls.append(key)
        return "blue"

    async def model(messages: List[Dict[str, Any]], tools: List[Dict[str, Any]]) -> Any:
        model_calls.append(messages[-1]["content"])
        await asyncio.sleep(0)
        return turns.pop(0)

    @CRAWLOS.workflow()
    async def chat(history: Any, message: str) -> Any:
        return await CRAWLOS.run_agent_async(
            model,
            message,
            history=history,
            tools=["recall"],
            return_transcript=True,
        )

    first_handle = await CRAWLOS.start_workflow_async(chat, None, "What is my colour?")
    first = await first_handle.get_result()
    assert first.output == "Your colour is blue."
    assert first.steps == 2
    assert first.tool_calls == 1
    assert [m["role"] for m in first.messages] == [
        "user",
        "assistant",
        "tool",
        "assistant",
    ]

    second_handle = await CRAWLOS.start_workflow_async(
        chat, json.loads(json.dumps(first.messages)), "Are you sure?"
    )
    second = await second_handle.get_result()
    assert second.output == "Still blue."
    assert second.steps == 1
    assert second.tool_calls == 0
    assert [m["role"] for m in second.messages] == [
        "user",
        "assistant",
        "tool",
        "assistant",
        "user",
        "assistant",
    ]
    assert model_calls == ["What is my colour?", '"blue"', "Are you sure?"]
    assert tool_calls == ["colour"]

    # Replaying the second run reuses its checkpointed model response.
    replayed = reexecute_workflow_by_id(crawlos, second_handle.workflow_id).get_result()
    assert replayed.output == "Still blue."
    assert replayed.messages == second.messages
    assert model_calls == ["What is my colour?", '"blue"', "Are you sure?"]
    assert tool_calls == ["colour"]
