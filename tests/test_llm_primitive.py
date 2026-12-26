"""Tests for the durable LLM call primitive (@CRAWLOS.llm / call_llm)."""

import asyncio
from typing import Any, AsyncIterator, Dict, Iterator, List

import pytest

from crawlos import CRAWLOS, CRAWLOSBudgetExceededError
from crawlos._error import CRAWLOSException
from crawlos._llm import llm_usage_cost
from tests.conftest import reexecute_workflow_by_id


def test_llm_is_durable_and_charged(crawlos: CRAWLOS) -> None:
    calls: List[str] = []

    @CRAWLOS.llm(provider="openai")
    def ask(prompt: str) -> Dict[str, Any]:
        calls.append(prompt)
        return {
            "text": f"reply:{prompt}",
            "usage": {"prompt_tokens": 100, "completion_tokens": 50},
        }

    @CRAWLOS.workflow(budget={"max_tokens": 1000, "max_cost_usd": 1.0})
    def run() -> Any:
        reply = ask("hello")
        return reply["text"], CRAWLOS.get_budget()

    handle = CRAWLOS.start_workflow(run)
    text, budget = handle.get_result()
    assert text == "reply:hello"
    assert calls == ["hello"]
    assert budget["usage"] == {"tokens": 150, "cost_usd": 0.0, "tool_calls": 0}

    # Replaying the workflow returns the checkpointed response without calling
    # the model (or charging tokens) again.
    replayed_text, replayed_budget = reexecute_workflow_by_id(
        crawlos, handle.workflow_id
    ).get_result()
    assert replayed_text == "reply:hello"
    assert replayed_budget["usage"] == {
        "tokens": 150,
        "cost_usd": 0.0,
        "tool_calls": 0,
    }
    assert calls == ["hello"]


def test_llm_cost_and_budget_enforcement(crawlos: CRAWLOS) -> None:
    @CRAWLOS.llm(input_cost_per_1m=1.0, output_cost_per_1m=2.0)
    def priced() -> Dict[str, Any]:
        return {"usage": {"input_tokens": 100, "output_tokens": 50}}

    @CRAWLOS.workflow(budget={"max_tokens": 1000, "max_cost_usd": 1.0})
    def run_priced() -> Any:
        priced()
        return CRAWLOS.get_budget()

    budget = CRAWLOS.start_workflow(run_priced).get_result()
    assert budget["usage"]["tokens"] == 150
    assert budget["usage"]["cost_usd"] == pytest.approx(0.0002)

    @CRAWLOS.llm(provider="openai")
    def expensive() -> Dict[str, Any]:
        return {"usage": {"prompt_tokens": 30, "completion_tokens": 30}}

    @CRAWLOS.workflow(budget={"max_tokens": 50})
    def run_tokens() -> None:
        expensive()

    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        CRAWLOS.start_workflow(run_tokens).get_result()
    assert exc_info.value.limit_name == "max_tokens"
    assert exc_info.value.usage["tokens"] == 60

    @CRAWLOS.workflow(budget={"max_cost_usd": 0.0001})
    def run_cost() -> None:
        priced()

    with pytest.raises(CRAWLOSBudgetExceededError) as exc_info:
        CRAWLOS.start_workflow(run_cost).get_result()
    assert exc_info.value.limit_name == "max_cost_usd"
    assert exc_info.value.usage["cost_usd"] == pytest.approx(0.0002)


def test_llm_missing_usage_only_raises_with_budget(crawlos: CRAWLOS) -> None:
    calls: List[int] = []

    @CRAWLOS.llm()
    def no_usage() -> Dict[str, Any]:
        calls.append(1)
        return {"text": "no usage here"}

    @CRAWLOS.workflow()
    def without_budget() -> Any:
        return no_usage()

    assert CRAWLOS.start_workflow(without_budget).get_result() == {
        "text": "no usage here"
    }

    @CRAWLOS.workflow(budget={"max_tokens": 10})
    def with_budget() -> None:
        no_usage()

    with pytest.raises(CRAWLOSException, match="no usage information"):
        CRAWLOS.start_workflow(with_budget).get_result()

    @CRAWLOS.llm(record_usage=False)
    def not_recorded() -> Dict[str, Any]:
        return {"text": "ignored"}

    @CRAWLOS.workflow(budget={"max_tokens": 10})
    def record_disabled() -> Any:
        not_recorded()
        return CRAWLOS.get_budget()

    budget = CRAWLOS.start_workflow(record_disabled).get_result()
    assert budget["limits"]["max_tokens"] == 10
    assert not budget["usage"]


@pytest.mark.asyncio
async def test_async_llm_is_durable_and_charged(crawlos: CRAWLOS) -> None:
    calls: List[str] = []

    @CRAWLOS.llm(provider="anthropic", input_cost_per_1m=3.0)
    async def ask(prompt: str) -> Dict[str, Any]:
        await asyncio.sleep(0)
        calls.append(prompt)
        return {
            "text": f"async:{prompt}",
            "usage": {"input_tokens": 20, "output_tokens": 10},
        }

    @CRAWLOS.workflow(budget={"max_tokens": 100, "max_cost_usd": 1.0})
    async def run() -> Any:
        reply = await ask("hi")
        return reply["text"], await CRAWLOS.get_budget_async()

    handle = await CRAWLOS.start_workflow_async(run)
    text, budget = await handle.get_result()
    assert text == "async:hi"
    assert calls == ["hi"]
    assert budget["usage"]["tokens"] == 30
    assert budget["usage"]["cost_usd"] == pytest.approx(0.00006)

    replayed_text, replayed_budget = await asyncio.to_thread(
        lambda: reexecute_workflow_by_id(crawlos, handle.workflow_id).get_result()
    )
    assert replayed_text == "async:hi"
    assert replayed_budget["usage"]["tokens"] == 30
    assert calls == ["hi"]


def test_sync_streaming_llm_extracts_usage_and_replays(crawlos: CRAWLOS) -> None:
    starts: List[str] = []

    @CRAWLOS.llm()
    def stream(prompt: str) -> Iterator[Dict[str, Any]]:
        starts.append(prompt)
        yield {
            "type": "message_start",
            "message": {"usage": {"input_tokens": 10, "output_tokens": 1}},
        }
        yield {"type": "content_block_delta", "delta": {"text": "hel"}}
        yield {"type": "content_block_delta", "delta": {"text": "lo"}}
        yield {"type": "message_delta", "usage": {"output_tokens": 20}}

    @CRAWLOS.workflow(budget={"max_tokens": 100})
    def run() -> Any:
        chunks = list(stream("greet"))
        return chunks, CRAWLOS.get_budget()

    handle = CRAWLOS.start_workflow(run)
    chunks, budget = handle.get_result()
    assert [c.get("delta", {}).get("text") for c in chunks[1:3]] == ["hel", "lo"]
    assert len(chunks) == 4
    assert budget["usage"]["tokens"] == 30
    assert starts == ["greet"]

    replayed_chunks, replayed_budget = reexecute_workflow_by_id(
        crawlos, handle.workflow_id
    ).get_result()
    assert [c.get("delta", {}).get("text") for c in replayed_chunks[1:3]] == [
        "hel",
        "lo",
    ]
    assert replayed_budget["usage"]["tokens"] == 30
    assert starts == ["greet"]


@pytest.mark.asyncio
async def test_async_streaming_llm_extracts_usage_and_replays(
    crawlos: CRAWLOS,
) -> None:
    starts: List[str] = []

    @CRAWLOS.llm()
    async def stream(prompt: str) -> AsyncIterator[Dict[str, Any]]:
        starts.append(prompt)
        yield {"choices": [{"delta": {"content": "hel"}}]}
        yield {"choices": [{"delta": {"content": "lo"}}]}
        yield {
            "choices": [],
            "usage": {"prompt_tokens": 12, "completion_tokens": 8},
        }

    @CRAWLOS.workflow(budget={"max_tokens": 100})
    async def run() -> Any:
        chunks = [chunk async for chunk in stream("greet")]
        return chunks, await CRAWLOS.get_budget_async()

    handle = await CRAWLOS.start_workflow_async(run)
    chunks, budget = await handle.get_result()
    assert len(chunks) == 3
    assert chunks[2]["usage"]["completion_tokens"] == 8
    assert budget["usage"]["tokens"] == 20
    assert starts == ["greet"]

    replayed_chunks, replayed_budget = await asyncio.to_thread(
        lambda: reexecute_workflow_by_id(crawlos, handle.workflow_id).get_result()
    )
    assert len(replayed_chunks) == 3
    assert replayed_chunks[0]["choices"][0]["delta"]["content"] == "hel"
    assert replayed_budget["usage"]["tokens"] == 20
    assert starts == ["greet"]


def test_call_llm_helper_is_durable(crawlos: CRAWLOS) -> None:
    calls: List[str] = []

    def fake_model(prompt: str, *, temperature: float = 0.0) -> Dict[str, Any]:
        calls.append(f"{prompt}:{temperature}")
        return {
            "content": f"answer:{prompt}",
            "usage": {"prompt_tokens": 40, "completion_tokens": 2},
        }

    @CRAWLOS.workflow(budget={"max_tokens": 100, "max_tool_calls": 1})
    def run() -> Any:
        reply = CRAWLOS.call_llm(
            fake_model,
            "q",
            temperature=0.5,
            provider="openai",
            name="fake_model_step",
            step_options={"max_attempts": 1},
        )
        return reply["content"], CRAWLOS.get_budget()

    handle = CRAWLOS.start_workflow(run)
    content, budget = handle.get_result()
    assert content == "answer:q"
    assert calls == ["q:0.5"]
    assert budget["usage"] == {"tokens": 42, "cost_usd": 0.0, "tool_calls": 0}

    replayed = reexecute_workflow_by_id(crawlos, handle.workflow_id).get_result()
    assert replayed[0] == "answer:q"
    assert replayed[1]["usage"]["tokens"] == 42
    assert calls == ["q:0.5"]

    starts: List[str] = []

    def gen_model(prompt: str) -> Iterator[Dict[str, Any]]:
        starts.append(prompt)
        yield {"delta": "a"}
        yield {"usage": {"prompt_tokens": 7, "completion_tokens": 3}}

    @CRAWLOS.workflow(budget={"max_tokens": 100})
    def run_generator() -> Any:
        chunks = list(CRAWLOS.call_llm(gen_model, "g"))
        return chunks, CRAWLOS.get_budget()

    gen_handle = CRAWLOS.start_workflow(run_generator)
    gen_chunks, gen_budget = gen_handle.get_result()
    assert [c.get("delta") for c in gen_chunks] == ["a", None]
    assert gen_budget["usage"]["tokens"] == 10
    assert starts == ["g"]
    replayed_gen = reexecute_workflow_by_id(
        crawlos, gen_handle.workflow_id
    ).get_result()
    assert [c.get("delta") for c in replayed_gen[0]] == ["a", None]
    assert replayed_gen[1]["usage"]["tokens"] == 10
    assert starts == ["g"]


@pytest.mark.asyncio
async def test_call_llm_async_helper(crawlos: CRAWLOS) -> None:
    calls: List[str] = []

    async def async_model(prompt: str) -> Dict[str, Any]:
        calls.append(prompt)
        return {
            "content": f"a:{prompt}",
            "usage": {"prompt_tokens": 9, "completion_tokens": 1},
        }

    def sync_model(prompt: str) -> Dict[str, Any]:
        calls.append(f"sync:{prompt}")
        return {
            "content": f"s:{prompt}",
            "usage": {"input_tokens": 4, "output_tokens": 2},
        }

    async def async_stream(prompt: str) -> AsyncIterator[Dict[str, Any]]:
        calls.append(f"stream:{prompt}")
        yield {"delta": "x"}
        yield {"usage": {"prompt_tokens": 3, "completion_tokens": 2}}

    @CRAWLOS.workflow(budget={"max_tokens": 100})
    async def run() -> Any:
        first = await CRAWLOS.call_llm_async(async_model, "one")
        second = await CRAWLOS.call_llm_async(sync_model, "two", provider="openai")
        stream = await CRAWLOS.call_llm_async(async_stream, "three")
        chunks = [chunk async for chunk in stream]
        return (
            first["content"],
            second["content"],
            chunks,
            await CRAWLOS.get_budget_async(),
        )

    handle = await CRAWLOS.start_workflow_async(run)
    first, second, chunks, budget = await handle.get_result()
    assert (first, second) == ("a:one", "s:two")
    assert chunks == [
        {"delta": "x"},
        {"usage": {"prompt_tokens": 3, "completion_tokens": 2}},
    ]
    assert budget["usage"]["tokens"] == 10 + 6 + 5
    assert calls == ["one", "sync:two", "stream:three"]

    replayed = await asyncio.to_thread(
        lambda: reexecute_workflow_by_id(crawlos, handle.workflow_id).get_result()
    )
    assert replayed[0] == "a:one"
    assert replayed[1] == "s:two"
    assert replayed[2] == chunks
    assert replayed[3]["usage"]["tokens"] == 21
    assert calls == ["one", "sync:two", "stream:three"]


@pytest.mark.asyncio
async def test_sync_llm_in_async_body_with_budget_fails_clearly(
    crawlos: CRAWLOS,
) -> None:
    @CRAWLOS.llm()
    def sync_llm(prompt: str) -> Dict[str, Any]:
        return {"text": prompt, "usage": {"prompt_tokens": 1, "completion_tokens": 1}}

    def raw_llm(prompt: str) -> Dict[str, Any]:
        return {"text": prompt, "usage": {"prompt_tokens": 1, "completion_tokens": 1}}

    @CRAWLOS.workflow()
    async def misuse() -> List[str]:
        await CRAWLOS.set_budget_async(max_tokens=10)
        messages: List[str] = []
        try:
            sync_llm("nope")
        except CRAWLOSException as exc:
            messages.append(str(exc))
        try:
            CRAWLOS.call_llm(raw_llm, "nope")
        except CRAWLOSException as exc:
            messages.append(str(exc))
        return messages

    handle = await CRAWLOS.start_workflow_async(misuse)
    messages = await handle.get_result()
    assert len(messages) == 2
    for message in messages:
        assert "async def" in message
        assert "call_llm_async" in message

    # Without an active budget the sync LLM still runs inside an async body.
    @CRAWLOS.workflow()
    async def allowed() -> Any:
        return sync_llm("ok")

    handle_ok = await CRAWLOS.start_workflow_async(allowed)
    assert (await handle_ok.get_result())["text"] == "ok"


def test_llm_validation_errors() -> None:
    with pytest.raises(CRAWLOSException, match="provider must be"):
        CRAWLOS.llm(provider="unknown")
    with pytest.raises(CRAWLOSException, match="input_cost_per_1m"):
        CRAWLOS.llm(input_cost_per_1m=-1.0)
    with pytest.raises(CRAWLOSException, match="output_cost_per_1m"):
        CRAWLOS.llm(output_cost_per_1m=float("nan"))
    with pytest.raises(CRAWLOSException, match="input_cost_per_1m"):
        CRAWLOS.llm(input_cost_per_1m=True)
    with pytest.raises(CRAWLOSException, match="record_usage"):
        CRAWLOS.llm(record_usage="yes")  # type: ignore[arg-type]

    async def async_fn(prompt: str) -> Dict[str, Any]:
        return {}

    with pytest.raises(CRAWLOSException, match="call_llm_async"):
        CRAWLOS.call_llm(async_fn, "x")
    with pytest.raises(CRAWLOSException, match="provider must be"):
        CRAWLOS.call_llm(lambda: {}, provider="bogus")
    with pytest.raises(CRAWLOSException, match="output_cost_per_1m"):
        CRAWLOS.call_llm(lambda: {}, output_cost_per_1m=-0.1)


def test_llm_usage_cost_providers_and_streams() -> None:
    assert llm_usage_cost(
        {"usage_metadata": {"prompt_token_count": 12, "candidates_token_count": 3}}
    ) == (15, 0.0)
    assert llm_usage_cost(
        {"usageMetadata": {"promptTokenCount": 7, "candidatesTokenCount": 2}},
        provider="google",
    ) == (9, 0.0)
    assert llm_usage_cost(
        [{"metadata": {"usage": {"inputTokens": 4, "outputTokens": 6}}}],
        provider="bedrock",
    ) == (10, 0.0)
    assert llm_usage_cost(
        [
            type("Chunk", (), {"usage": None})(),
            type(
                "Chunk",
                (),
                {
                    "usage": type(
                        "Usage", (), {"prompt_tokens": 11, "completion_tokens": 5}
                    )()
                },
            )(),
        ],
        provider="openai",
    ) == (16, 0.0)
    assert llm_usage_cost(
        [{"response": {"usage": {"input_tokens": 8, "output_tokens": 4}}}],
        provider="openai",
    ) == (12, 0.0)
    assert llm_usage_cost(
        [
            {
                "type": "message_start",
                "message": {"usage": {"input_tokens": 10, "output_tokens": 1}},
            },
            {"type": "message_delta", "usage": {"output_tokens": 20}},
        ],
        provider="anthropic",
    ) == (30, 0.0)
    # OpenAI Responses API style object with input_tokens/output_tokens.
    assert (
        llm_usage_cost(
            {"usage": {"input_tokens": 3, "output_tokens": 4}},
            provider="openai",
            input_cost_per_1m=2.0,
            output_cost_per_1m=5.0,
        )[0]
        == 7
    )
    with pytest.raises(CRAWLOSException, match="no usage information"):
        llm_usage_cost({"text": "nothing"})
    with pytest.raises(CRAWLOSException, match="no usage information"):
        llm_usage_cost([{"choices": [{"delta": {"content": "x"}}]}])
    with pytest.raises(CRAWLOSException, match="non-negative"):
        llm_usage_cost({"usage": {"prompt_tokens": -1, "completion_tokens": 1}})
    with pytest.raises(CRAWLOSException, match="provider must be"):
        llm_usage_cost({}, provider="nope")
    with pytest.raises(CRAWLOSException, match="non-negative"):
        llm_usage_cost({}, input_cost_per_1m=-0.5)
