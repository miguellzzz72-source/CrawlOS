"""Tests for the OpenAI and Anthropic provider adapters (fake SDK clients)."""

import asyncio
import json
import types
from typing import Any, Dict, List

import pytest

import crawlos.integrations.anthropic as anthropic_integration
import crawlos.integrations.openai as openai_integration
from crawlos import CRAWLOS
from crawlos._error import CRAWLOSException
from crawlos.integrations.anthropic import (
    anthropic_model,
    anthropic_model_async,
    to_anthropic_messages,
)
from crawlos.integrations.openai import openai_model, openai_model_async


class _Dumpable:
    """Mimics an SDK response object with a ``model_dump`` method."""

    def __init__(self, data: Dict[str, Any]) -> None:
        self._data = data

    def model_dump(self) -> Dict[str, Any]:
        return self._data


class _FakeOpenAICompletions:
    def __init__(self, responses: List[Any], calls: List[Dict[str, Any]]) -> None:
        self._responses = responses
        self._calls = calls

    def create(self, **kwargs: Any) -> Any:
        self._calls.append(kwargs)
        return self._responses.pop(0)


class _FakeOpenAIClient:
    def __init__(self, responses: List[Any], calls: List[Dict[str, Any]]) -> None:
        self.chat = types.SimpleNamespace(
            completions=_FakeOpenAICompletions(responses, calls)
        )


class _FakeAsyncOpenAICompletions:
    def __init__(self, responses: List[Any], calls: List[Dict[str, Any]]) -> None:
        self._responses = responses
        self._calls = calls

    async def create(self, **kwargs: Any) -> Any:
        await asyncio.sleep(0)
        self._calls.append(kwargs)
        return self._responses.pop(0)


class _FakeAsyncOpenAIClient:
    def __init__(self, responses: List[Any], calls: List[Dict[str, Any]]) -> None:
        self.chat = types.SimpleNamespace(
            completions=_FakeAsyncOpenAICompletions(responses, calls)
        )


class _FakeAnthropicMessages:
    def __init__(self, responses: List[Any], calls: List[Dict[str, Any]]) -> None:
        self._responses = responses
        self._calls = calls

    def create(self, **kwargs: Any) -> Any:
        self._calls.append(kwargs)
        return self._responses.pop(0)


class _FakeAnthropicClient:
    def __init__(self, responses: List[Any], calls: List[Dict[str, Any]]) -> None:
        self.messages = _FakeAnthropicMessages(responses, calls)


class _FakeAsyncAnthropicMessages:
    def __init__(self, responses: List[Any], calls: List[Dict[str, Any]]) -> None:
        self._responses = responses
        self._calls = calls

    async def create(self, **kwargs: Any) -> Any:
        await asyncio.sleep(0)
        self._calls.append(kwargs)
        return self._responses.pop(0)


class _FakeAsyncAnthropicClient:
    def __init__(self, responses: List[Any], calls: List[Dict[str, Any]]) -> None:
        self.messages = _FakeAsyncAnthropicMessages(responses, calls)


# ---------------------------------------------------------------------------
# OpenAI adapter
# ---------------------------------------------------------------------------


def test_openai_model_adapter_runs_durable_agent(crawlos: CRAWLOS) -> None:
    calls: List[Dict[str, Any]] = []
    responses = [
        {
            "choices": [
                {
                    "message": {
                        "role": "assistant",
                        "content": None,
                        "tool_calls": [
                            {
                                "id": "call_1",
                                "type": "function",
                                "function": {
                                    "name": "lookup",
                                    "arguments": json.dumps({"x": 1}),
                                },
                            }
                        ],
                    }
                }
            ],
            "usage": {"prompt_tokens": 20, "completion_tokens": 5},
        },
        {
            "choices": [{"message": {"role": "assistant", "content": "answer"}}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 2},
        },
    ]

    @CRAWLOS.tool()
    def lookup(x: int) -> Dict[str, Any]:
        return {"x": x}

    model = openai_model(
        "gpt-test",
        client=_FakeOpenAIClient(responses, calls),
        temperature=0.2,
        max_tokens=100,
    )

    @CRAWLOS.workflow(budget={"max_tool_calls": 3, "max_tokens": 1000})
    def run() -> Any:
        result = CRAWLOS.run_agent(
            model, "hi", tools=["lookup"], return_transcript=True
        )
        return result, CRAWLOS.get_budget()

    result, budget = CRAWLOS.start_workflow(run).get_result()
    assert result.output == "answer"
    assert result.tool_calls == 1
    assert budget["usage"] == {"tokens": 37, "cost_usd": 0.0, "tool_calls": 1}
    assert len(calls) == 2
    first = calls[0]
    assert first["model"] == "gpt-test"
    assert first["temperature"] == 0.2
    assert first["max_tokens"] == 100
    assert first["messages"] == [{"role": "user", "content": "hi"}]
    assert first["tools"] == [
        {
            "type": "function",
            "function": {
                "name": "lookup",
                "description": "",
                "parameters": {
                    "type": "object",
                    "properties": {},
                    "additionalProperties": True,
                },
            },
        }
    ]
    assert calls[1]["messages"][-1]["role"] == "tool"


def test_openai_model_normalizes_anthropic_schemas() -> None:
    calls: List[Dict[str, Any]] = []
    model = openai_model(
        "gpt-test",
        client=_FakeOpenAIClient(
            [_Dumpable({"choices": [{"message": {"content": "ok"}}]})], calls
        ),
    )
    result = model(
        [{"role": "user", "content": "hi"}],
        [
            {
                "name": "lookup",
                "description": "Look up",
                "input_schema": {"type": "object", "properties": {}},
            }
        ],
    )
    assert result["choices"][0]["message"]["content"] == "ok"
    assert calls[0]["tools"] == [
        {
            "type": "function",
            "function": {
                "name": "lookup",
                "description": "Look up",
                "parameters": {"type": "object", "properties": {}},
            },
        }
    ]


@pytest.mark.asyncio
async def test_openai_model_async_adapter(crawlos: CRAWLOS) -> None:
    calls: List[Dict[str, Any]] = []
    responses = [
        {
            "choices": [
                {
                    "message": {
                        "role": "assistant",
                        "content": None,
                        "tool_calls": [
                            {
                                "id": "call_1",
                                "type": "function",
                                "function": {
                                    "name": "fetch",
                                    "arguments": json.dumps({"item": "x"}),
                                },
                            }
                        ],
                    }
                }
            ],
            "usage": {"prompt_tokens": 5, "completion_tokens": 3},
        },
        {
            "choices": [{"message": {"role": "assistant", "content": "done"}}],
            "usage": {"prompt_tokens": 4, "completion_tokens": 2},
        },
    ]

    @CRAWLOS.tool()
    async def fetch(item: str) -> Dict[str, Any]:
        await asyncio.sleep(0)
        return {"item": item}

    model = openai_model_async(
        "gpt-test", client=_FakeAsyncOpenAIClient(responses, calls)
    )

    @CRAWLOS.workflow(budget={"max_tool_calls": 2, "max_tokens": 100})
    async def run() -> Any:
        result = await CRAWLOS.run_agent_async(
            model, "go", tools=["fetch"], return_transcript=True
        )
        return result, await CRAWLOS.get_budget_async()

    handle = await CRAWLOS.start_workflow_async(run)
    result, budget = await handle.get_result()
    assert result.output == "done"
    assert result.tool_calls == 1
    assert budget["usage"] == {"tokens": 14, "cost_usd": 0.0, "tool_calls": 1}
    assert len(calls) == 2


def test_openai_adapter_requires_package(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(openai_integration, "_OpenAI", None)
    model = openai_model("gpt-test")
    with pytest.raises(CRAWLOSException, match="crawlos\\[openai\\]"):
        model([{"role": "user", "content": "hi"}], [])


@pytest.mark.asyncio
async def test_openai_async_adapter_requires_package(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(openai_integration, "_AsyncOpenAI", None)
    model = openai_model_async("gpt-test")
    with pytest.raises(CRAWLOSException, match="crawlos\\[openai\\]"):
        await model([{"role": "user", "content": "hi"}], [])


def test_openai_adapter_validates_options() -> None:
    with pytest.raises(CRAWLOSException, match="non-empty string"):
        openai_model("")
    with pytest.raises(CRAWLOSException, match="temperature"):
        openai_model("gpt-test", temperature="hot")  # type: ignore[arg-type]
    with pytest.raises(CRAWLOSException, match="max_tokens"):
        openai_model("gpt-test", max_tokens=0)


# ---------------------------------------------------------------------------
# Anthropic adapter
# ---------------------------------------------------------------------------


def test_to_anthropic_messages_converts_transcript() -> None:
    messages: List[Dict[str, Any]] = [
        {"role": "system", "content": "sys1"},
        {"role": "system", "content": "sys2"},
        {"role": "user", "content": "hi"},
        {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {
                    "id": "c1",
                    "type": "function",
                    "function": {"name": "a", "arguments": '{"x": 1}'},
                },
                {
                    "id": "c2",
                    "type": "function",
                    "function": {"name": "b", "arguments": ""},
                },
            ],
        },
        {"role": "tool", "tool_call_id": "c1", "name": "a", "content": "r1"},
        {"role": "tool", "tool_call_id": "c2", "name": "b", "content": "r2"},
    ]
    system, converted = to_anthropic_messages(messages)
    assert system == "sys1\n\nsys2"
    assert converted == [
        {"role": "user", "content": "hi"},
        {
            "role": "assistant",
            "content": [
                {"type": "tool_use", "id": "c1", "name": "a", "input": {"x": 1}},
                {"type": "tool_use", "id": "c2", "name": "b", "input": {}},
            ],
        },
        {
            "role": "user",
            "content": [
                {"type": "tool_result", "tool_use_id": "c1", "content": "r1"},
                {"type": "tool_result", "tool_use_id": "c2", "content": "r2"},
            ],
        },
    ]


def test_to_anthropic_messages_rejects_bad_arguments() -> None:
    with pytest.raises(CRAWLOSException, match="Invalid JSON arguments"):
        to_anthropic_messages(
            [
                {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": "c1",
                            "type": "function",
                            "function": {"name": "a", "arguments": "{not json"},
                        }
                    ],
                }
            ]
        )


def test_anthropic_model_adapter_runs_durable_agent(crawlos: CRAWLOS) -> None:
    calls: List[Dict[str, Any]] = []
    responses = [
        _Dumpable(
            {
                "content": [
                    {"type": "text", "text": "thinking"},
                    {
                        "type": "tool_use",
                        "id": "toolu_1",
                        "name": "lookup",
                        "input": {"x": 2},
                    },
                ],
                "usage": {"input_tokens": 15, "output_tokens": 4},
            }
        ),
        {
            "content": [{"type": "text", "text": "done"}],
            "usage": {"input_tokens": 8, "output_tokens": 2},
        },
    ]

    @CRAWLOS.tool()
    def lookup(x: int) -> Dict[str, Any]:
        return {"x": x}

    model = anthropic_model(
        "claude-test",
        client=_FakeAnthropicClient(responses, calls),
        max_tokens=512,
    )

    @CRAWLOS.workflow(budget={"max_tool_calls": 3, "max_tokens": 1000})
    def run() -> Any:
        result = CRAWLOS.run_agent(
            model,
            "hi",
            system_prompt="You are helpful.",
            tools=["lookup"],
            return_transcript=True,
        )
        return result, CRAWLOS.get_budget()

    result, budget = CRAWLOS.start_workflow(run).get_result()
    assert result.output == "done"
    assert result.tool_calls == 1
    assert budget["usage"] == {"tokens": 29, "cost_usd": 0.0, "tool_calls": 1}
    assert len(calls) == 2

    first = calls[0]
    assert first["model"] == "claude-test"
    assert first["max_tokens"] == 512
    assert first["system"] == "You are helpful."
    assert first["messages"] == [{"role": "user", "content": "hi"}]
    assert first["tools"] == [
        {
            "name": "lookup",
            "input_schema": {
                "type": "object",
                "properties": {},
                "additionalProperties": True,
            },
            "description": "",
        }
    ]

    second = calls[1]
    assert second["messages"] == [
        {"role": "user", "content": "hi"},
        {
            "role": "assistant",
            "content": [
                {"type": "text", "text": "thinking"},
                {
                    "type": "tool_use",
                    "id": "toolu_1",
                    "name": "lookup",
                    "input": {"x": 2},
                },
            ],
        },
        {
            "role": "user",
            "content": [
                {
                    "type": "tool_result",
                    "tool_use_id": "toolu_1",
                    "content": '{"x": 2}',
                }
            ],
        },
    ]


@pytest.mark.asyncio
async def test_anthropic_model_async_adapter(crawlos: CRAWLOS) -> None:
    calls: List[Dict[str, Any]] = []
    responses = [
        {
            "content": [{"type": "text", "text": "async done"}],
            "usage": {"input_tokens": 6, "output_tokens": 3},
        }
    ]
    model = anthropic_model_async(
        "claude-test", client=_FakeAsyncAnthropicClient(responses, calls)
    )

    @CRAWLOS.workflow(budget={"max_tokens": 100})
    async def run() -> Any:
        result = await CRAWLOS.run_agent_async(model, "hello")
        return result, await CRAWLOS.get_budget_async()

    handle = await CRAWLOS.start_workflow_async(run)
    result, budget = await handle.get_result()
    assert result == "async done"
    assert budget["usage"] == {"tokens": 9, "cost_usd": 0.0, "tool_calls": 0}
    assert calls[0]["messages"] == [{"role": "user", "content": "hello"}]
    assert "tools" not in calls[0]


def test_anthropic_adapter_requires_package(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(anthropic_integration, "_Anthropic", None)
    model = anthropic_model("claude-test")
    with pytest.raises(CRAWLOSException, match="crawlos\\[anthropic\\]"):
        model([{"role": "user", "content": "hi"}], [])


@pytest.mark.asyncio
async def test_anthropic_async_adapter_requires_package(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(anthropic_integration, "_AsyncAnthropic", None)
    model = anthropic_model_async("claude-test")
    with pytest.raises(CRAWLOSException, match="crawlos\\[anthropic\\]"):
        await model([{"role": "user", "content": "hi"}], [])


def test_anthropic_adapter_validates_options() -> None:
    with pytest.raises(CRAWLOSException, match="non-empty string"):
        anthropic_model("")
    with pytest.raises(CRAWLOSException, match="temperature"):
        anthropic_model("claude-test", temperature=True)  # type: ignore[arg-type]
    with pytest.raises(CRAWLOSException, match="max_tokens"):
        anthropic_model("claude-test", max_tokens=0)


def test_anthropic_adapter_continues_conversation_with_history(
    crawlos: CRAWLOS,
) -> None:
    calls: List[Dict[str, Any]] = []
    responses = [
        {
            "content": [
                {
                    "type": "tool_use",
                    "id": "toolu_1",
                    "name": "lookup",
                    "input": {"x": 2},
                }
            ],
            "usage": {"input_tokens": 10, "output_tokens": 3},
        },
        {
            "content": [{"type": "text", "text": "x is 2"}],
            "usage": {"input_tokens": 8, "output_tokens": 2},
        },
        {
            "content": [{"type": "text", "text": "yes, x is 2"}],
            "usage": {"input_tokens": 12, "output_tokens": 2},
        },
    ]
    client = _FakeAnthropicClient(responses, calls)

    @CRAWLOS.tool()
    def lookup(x: int) -> Dict[str, Any]:
        return {"x": x}

    @CRAWLOS.workflow()
    def chat(history: Any, message: str) -> Any:
        model = anthropic_model("claude-test", client=client)
        return CRAWLOS.run_agent(
            model,
            message,
            system_prompt="You are helpful.",
            history=history,
            tools=["lookup"],
            return_transcript=True,
        )

    first = CRAWLOS.start_workflow(chat, None, "look up x").get_result()
    assert first.output == "x is 2"
    assert [m["role"] for m in first.messages] == [
        "system",
        "user",
        "assistant",
        "tool",
        "assistant",
    ]

    second = CRAWLOS.start_workflow(
        chat, json.loads(json.dumps(first.messages)), "is that right?"
    ).get_result()
    assert second.output == "yes, x is 2"
    assert len(calls) == 3
    last = calls[2]
    assert last["system"] == "You are helpful."
    assert last["messages"] == [
        {"role": "user", "content": "look up x"},
        {
            "role": "assistant",
            "content": [
                {
                    "type": "tool_use",
                    "id": "toolu_1",
                    "name": "lookup",
                    "input": {"x": 2},
                }
            ],
        },
        {
            "role": "user",
            "content": [
                {
                    "type": "tool_result",
                    "tool_use_id": "toolu_1",
                    "content": '{"x": 2}',
                }
            ],
        },
        {"role": "assistant", "content": "x is 2"},
        {"role": "user", "content": "is that right?"},
    ]


@pytest.mark.parametrize("provider", ["openai", "anthropic"])
def test_sync_adapter_rejects_async_client_response(
    crawlos: CRAWLOS, provider: str
) -> None:
    @CRAWLOS.workflow()
    def workflow() -> Any:
        model = (
            openai_model("m", client=_FakeAsyncOpenAIClient([], []))
            if provider == "openai"
            else anthropic_model("m", client=_FakeAsyncAnthropicClient([], []))
        )
        return CRAWLOS.run_agent(model, "hi", tools=[])

    with pytest.raises(CRAWLOSException, match=f"use {provider}_model_async"):
        CRAWLOS.start_workflow(workflow).get_result()


@pytest.mark.asyncio
@pytest.mark.parametrize("provider", ["openai", "anthropic"])
async def test_async_adapter_rejects_sync_client_response(
    crawlos: CRAWLOS, provider: str
) -> None:
    @CRAWLOS.workflow()
    async def workflow() -> Any:
        model = (
            openai_model_async("m", client=_FakeOpenAIClient(["x"], []))
            if provider == "openai"
            else anthropic_model_async("m", client=_FakeAnthropicClient(["x"], []))
        )
        return await CRAWLOS.run_agent_async(model, "hi", tools=[])

    with pytest.raises(CRAWLOSException, match=f"use {provider}_model with"):
        handle = await CRAWLOS.start_workflow_async(workflow)
        await handle.get_result()
