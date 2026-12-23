"""Durable LLM calls: checkpoint model responses and account their usage.

``@CRAWLOS.llm()`` wraps a function that calls an LLM provider in a durable
step. The response is checkpointed once per workflow run, so a replay or crash
recovery returns the recorded response without calling (or paying for) the
model again. When the workflow has an active budget, token usage extracted from
the response is charged to it through ``CRAWLOS.record_usage``.

Streaming functions are supported: a sync or async generator is materialized
into a picklable recorded stream inside the step and replayed chunk-by-chunk.
The provider is auto-detected from the response's usage fields, or can be one
of ``openai``, ``anthropic``, ``google`` or ``bedrock``.
"""

from __future__ import annotations

import functools
import inspect
import math
from collections.abc import Mapping
from typing import (
    Any,
    AsyncIterator,
    Callable,
    Dict,
    Iterator,
    List,
    Optional,
    Tuple,
)

from . import _agent
from ._core import StepOptions
from ._error import CRAWLOSException

LLM_PROVIDERS = ("auto", "openai", "anthropic", "google", "bedrock")

_PROVIDER_FIELDS: Dict[str, Tuple[Tuple[str, str], ...]] = {
    "openai": (
        ("prompt_tokens", "completion_tokens"),
        ("input_tokens", "output_tokens"),
    ),
    "anthropic": (("input_tokens", "output_tokens"),),
    "google": (
        ("prompt_token_count", "candidates_token_count"),
        ("promptTokenCount", "candidatesTokenCount"),
    ),
    "bedrock": (
        ("inputTokens", "outputTokens"),
        ("input_tokens", "output_tokens"),
    ),
}
_AUTO_FIELDS: Tuple[Tuple[str, str], ...] = (
    ("prompt_tokens", "completion_tokens"),
    ("input_tokens", "output_tokens"),
    ("prompt_token_count", "candidates_token_count"),
    ("promptTokenCount", "candidatesTokenCount"),
    ("inputTokens", "outputTokens"),
)
# Attribute / key names that hold a usage container.
_USAGE_KEYS = ("usage", "usage_metadata", "usageMetadata")
# Attribute / key names that wrap another response or event worth inspecting.
_WRAPPER_KEYS = ("response", "message", "event", "result", "metadata")
_MAX_USAGE_DEPTH = 6


class _RecordedStream:
    """Picklable chunks checkpointed by a durable streaming LLM step."""

    def __init__(self, chunks: List[Any]) -> None:
        self.chunks = list(chunks)


class _RecordedAsyncStream(_RecordedStream):
    """Async streaming variant of :class:`_RecordedStream`."""


def validate_provider(provider: str) -> str:
    if provider not in LLM_PROVIDERS:
        raise CRAWLOSException(
            "provider must be one of 'auto', 'openai', 'anthropic', 'google' or "
            f"'bedrock', got {provider!r}"
        )
    return provider


def validate_price(label: str, price: Optional[float]) -> Optional[float]:
    if price is None:
        return None
    if (
        isinstance(price, bool)
        or not isinstance(price, (int, float))
        or not math.isfinite(price)
        or price < 0
    ):
        raise CRAWLOSException(
            f"{label} must be a non-negative number, got {price!r}"
        )
    return float(price)


def _usage_field(container: Any, name: str) -> Any:
    if isinstance(container, Mapping):
        return container.get(name)
    return getattr(container, name, None)


def _token_value(label: str, value: Any) -> int:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value < 0
    ):
        raise CRAWLOSException(
            f"LLM usage {label} must be a non-negative number, got {value!r}"
        )
    return int(value)


def _extract_container_usage(
    container: Any, pairs: Tuple[Tuple[str, str], ...]
) -> Optional[Tuple[int, int]]:
    if container is None:
        return None
    for input_field, output_field in pairs:
        raw_input = _usage_field(container, input_field)
        raw_output = _usage_field(container, output_field)
        if raw_input is None and raw_output is None:
            continue
        input_tokens = 0 if raw_input is None else _token_value(input_field, raw_input)
        output_tokens = (
            0 if raw_output is None else _token_value(output_field, raw_output)
        )
        return input_tokens, output_tokens
    return None


def _collect_usage_containers(response: Any) -> List[Any]:
    """Collect usage objects from a response, a chunk list or nested events."""
    found: List[Any] = []

    def visit(value: Any, depth: int) -> None:
        if value is None or depth > _MAX_USAGE_DEPTH:
            return
        if isinstance(value, (list, tuple)):
            for item in value:
                visit(item, depth + 1)
            return
        if isinstance(value, Mapping):
            for key in _USAGE_KEYS:
                nested = value.get(key)
                if nested is not None and not callable(nested):
                    found.append(nested)
            for key in _WRAPPER_KEYS:
                nested = value.get(key)
                if nested is not None and not callable(nested):
                    visit(nested, depth + 1)
            return
        for key in _USAGE_KEYS:
            nested = getattr(value, key, None)
            if nested is not None and not callable(nested):
                found.append(nested)
        for key in _WRAPPER_KEYS:
            nested = getattr(value, key, None)
            if nested is not None and not callable(nested):
                visit(nested, depth + 1)

    visit(response, 0)
    return found


def llm_usage_cost(
    response: Any,
    *,
    provider: str = "auto",
    input_cost_per_1m: Optional[float] = None,
    output_cost_per_1m: Optional[float] = None,
) -> Tuple[int, float]:
    """Extract ``(total_tokens, cost_usd)`` from an LLM response or stream.

    ``response`` may be a provider response object or dict, a list of streaming
    chunks (dicts or SDK event objects), or nested wrapper objects such as the
    OpenAI Responses ``response`` event or Anthropic ``message`` / ``usage``
    events. Across multiple usage containers the highest input and output
    counts win, which handles cumulative stream usage.
    """
    validate_provider(provider)
    validate_price("input_cost_per_1m", input_cost_per_1m)
    validate_price("output_cost_per_1m", output_cost_per_1m)
    pairs = _PROVIDER_FIELDS[provider] if provider != "auto" else _AUTO_FIELDS
    containers = _collect_usage_containers(response)
    found = False
    input_tokens = 0
    output_tokens = 0
    for container in containers:
        usage = _extract_container_usage(container, pairs)
        if usage is None:
            continue
        found = True
        input_tokens = max(input_tokens, usage[0])
        output_tokens = max(output_tokens, usage[1])
    if not found:
        raise CRAWLOSException("LLM response has no usage information")

    cost_usd = 0.0
    if input_cost_per_1m is not None:
        cost_usd += float(input_cost_per_1m) * input_tokens / 1_000_000
    if output_cost_per_1m is not None:
        cost_usd += float(output_cost_per_1m) * output_tokens / 1_000_000
    return input_tokens + output_tokens, cost_usd


def _validate_llm_options(
    provider: str,
    input_cost_per_1m: Optional[float],
    output_cost_per_1m: Optional[float],
    record_usage: bool,
) -> None:
    validate_provider(provider)
    validate_price("input_cost_per_1m", input_cost_per_1m)
    validate_price("output_cost_per_1m", output_cost_per_1m)
    if not isinstance(record_usage, bool):
        raise CRAWLOSException(
            f"record_usage must be a bool, got {record_usage!r}"
        )


def _ensure_sync_llm_allowed(step_name: str, record_usage: bool) -> None:
    if (
        record_usage
        and _agent._running_event_loop()
        and _agent._active_budget_limits() is not None
    ):
        raise CRAWLOSException(
            f"Sync LLM function '{step_name}' was called inside an async workflow "
            "body, where a durable budget cannot be charged without blocking the "
            "event loop. Define the LLM function as `async def` and await it, or "
            "use `await CRAWLOS.call_llm_async(...)`."
        )


def _charge_llm_usage_sync(
    value: Any,
    *,
    provider: str,
    input_cost_per_1m: Optional[float],
    output_cost_per_1m: Optional[float],
    record_usage: bool,
) -> None:
    if not record_usage or _agent._active_budget_limits() is None:
        return
    tokens, cost_usd = llm_usage_cost(
        value,
        provider=provider,
        input_cost_per_1m=input_cost_per_1m,
        output_cost_per_1m=output_cost_per_1m,
    )
    _agent.record_usage(tokens=tokens, cost_usd=cost_usd)


async def _charge_llm_usage_async(
    value: Any,
    *,
    provider: str,
    input_cost_per_1m: Optional[float],
    output_cost_per_1m: Optional[float],
    record_usage: bool,
) -> None:
    if not record_usage or _agent._active_budget_limits() is None:
        return
    tokens, cost_usd = llm_usage_cost(
        value,
        provider=provider,
        input_cost_per_1m=input_cost_per_1m,
        output_cost_per_1m=output_cost_per_1m,
    )
    await _agent.record_usage_async(tokens=tokens, cost_usd=cost_usd)


async def _iterate_async(chunks: List[Any]) -> AsyncIterator[Any]:
    for chunk in chunks:
        yield chunk


def make_llm_decorator(
    cls: Any,
    *,
    name: Optional[str] = None,
    provider: str = "auto",
    input_cost_per_1m: Optional[float] = None,
    output_cost_per_1m: Optional[float] = None,
    record_usage: bool = True,
    retries_allowed: bool = False,
    interval_seconds: float = 1.0,
    max_attempts: int = 3,
    backoff_rate: float = 2.0,
    max_interval_seconds: float = 3600,
    should_retry: Optional[Callable[[BaseException], Any]] = None,
    timeout_seconds: Optional[float] = None,
    durable_retries: bool = False,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Build the ``@CRAWLOS.llm()`` decorator."""
    _validate_llm_options(provider, input_cost_per_1m, output_cost_per_1m, record_usage)
    step_kwargs: Dict[str, Any] = {
        "retries_allowed": retries_allowed,
        "interval_seconds": interval_seconds,
        "max_attempts": max_attempts,
        "backoff_rate": backoff_rate,
        "max_interval_seconds": max_interval_seconds,
        "should_retry": should_retry,
        "timeout_seconds": timeout_seconds,
        "durable_retries": durable_retries,
    }

    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        return _build_llm_callable(
            cls,
            fn,
            name=name,
            provider=provider,
            input_cost_per_1m=input_cost_per_1m,
            output_cost_per_1m=output_cost_per_1m,
            record_usage=record_usage,
            step_kwargs=step_kwargs,
        )

    return decorator


def _build_llm_callable(
    cls: Any,
    fn: Callable[..., Any],
    *,
    name: Optional[str],
    provider: str,
    input_cost_per_1m: Optional[float],
    output_cost_per_1m: Optional[float],
    record_usage: bool,
    step_kwargs: Dict[str, Any],
) -> Callable[..., Any]:
    step_name: str = (
        name
        if name is not None
        else str(getattr(fn, "__qualname__", getattr(fn, "__name__", "llm")))
    )

    if inspect.isasyncgenfunction(fn):

        @functools.wraps(fn)
        async def async_stream_inner(*args: Any, **kwargs: Any) -> _RecordedAsyncStream:
            chunks = [chunk async for chunk in fn(*args, **kwargs)]
            return _RecordedAsyncStream(chunks)

        async_stream_step = cls.step(name=name, **step_kwargs)(async_stream_inner)

        @functools.wraps(fn)
        async def async_stream_wrapper(*args: Any, **kwargs: Any) -> AsyncIterator[Any]:
            recorded: _RecordedAsyncStream = await async_stream_step(*args, **kwargs)
            await _charge_llm_usage_async(
                recorded.chunks,
                provider=provider,
                input_cost_per_1m=input_cost_per_1m,
                output_cost_per_1m=output_cost_per_1m,
                record_usage=record_usage,
            )
            for chunk in recorded.chunks:
                yield chunk

        wrapper: Callable[..., Any] = async_stream_wrapper
    elif inspect.isgeneratorfunction(fn):

        @functools.wraps(fn)
        def stream_inner(*args: Any, **kwargs: Any) -> _RecordedStream:
            return _RecordedStream(list(fn(*args, **kwargs)))

        stream_step = cls.step(name=name, **step_kwargs)(stream_inner)

        @functools.wraps(fn)
        def stream_wrapper(*args: Any, **kwargs: Any) -> Iterator[Any]:
            _ensure_sync_llm_allowed(step_name, record_usage)
            recorded: _RecordedStream = stream_step(*args, **kwargs)
            _charge_llm_usage_sync(
                recorded.chunks,
                provider=provider,
                input_cost_per_1m=input_cost_per_1m,
                output_cost_per_1m=output_cost_per_1m,
                record_usage=record_usage,
            )
            yield from recorded.chunks

        wrapper = stream_wrapper
    elif inspect.iscoroutinefunction(fn):

        @functools.wraps(fn)
        async def async_inner(*args: Any, **kwargs: Any) -> Any:
            return await fn(*args, **kwargs)

        async_step = cls.step(name=name, **step_kwargs)(async_inner)

        @functools.wraps(fn)
        async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
            result = await async_step(*args, **kwargs)
            await _charge_llm_usage_async(
                result,
                provider=provider,
                input_cost_per_1m=input_cost_per_1m,
                output_cost_per_1m=output_cost_per_1m,
                record_usage=record_usage,
            )
            return result

        wrapper = async_wrapper
    else:

        @functools.wraps(fn)
        def sync_inner(*args: Any, **kwargs: Any) -> Any:
            return fn(*args, **kwargs)

        sync_step = cls.step(name=name, **step_kwargs)(sync_inner)

        @functools.wraps(fn)
        def sync_wrapper(*args: Any, **kwargs: Any) -> Any:
            _ensure_sync_llm_allowed(step_name, record_usage)
            result = sync_step(*args, **kwargs)
            _charge_llm_usage_sync(
                result,
                provider=provider,
                input_cost_per_1m=input_cost_per_1m,
                output_cost_per_1m=output_cost_per_1m,
                record_usage=record_usage,
            )
            return result

        wrapper = sync_wrapper

    setattr(wrapper, "_crawlos_llm", True)
    setattr(wrapper, "_crawlos_llm_name", step_name)
    return wrapper


def _call_step_options(
    fn: Callable[..., Any], step_options: Optional[StepOptions], name: Optional[str]
) -> StepOptions:
    options: Dict[str, Any] = dict(step_options) if step_options else {}
    if name is not None:
        options["name"] = name
    if not options.get("name"):
        options["name"] = str(
            getattr(fn, "__qualname__", getattr(fn, "__name__", "llm"))
        )
    return options  # type: ignore[return-value]


def call_llm(
    cls: Any,
    fn: Callable[..., Any],
    args: Tuple[Any, ...],
    kwargs: Dict[str, Any],
    *,
    provider: str = "auto",
    input_cost_per_1m: Optional[float] = None,
    output_cost_per_1m: Optional[float] = None,
    record_usage: bool = True,
    step_options: Optional[StepOptions] = None,
    name: Optional[str] = None,
) -> Any:
    """Run ``fn(*args, **kwargs)`` once as a durable step and charge its usage."""
    _validate_llm_options(provider, input_cost_per_1m, output_cost_per_1m, record_usage)
    if getattr(fn, "_crawlos_llm", False):
        return fn(*args, **kwargs)
    if inspect.iscoroutinefunction(fn) or inspect.isasyncgenfunction(fn):
        raise CRAWLOSException(
            "CRAWLOS.call_llm() requires a synchronous function. For async LLM "
            "functions use `await CRAWLOS.call_llm_async(...)`."
        )
    options = _call_step_options(fn, step_options, name)
    step_name = str(options["name"])
    charge_kwargs: Dict[str, Any] = {
        "provider": provider,
        "input_cost_per_1m": input_cost_per_1m,
        "output_cost_per_1m": output_cost_per_1m,
        "record_usage": record_usage,
    }

    if inspect.isgeneratorfunction(fn):

        def stream_inner(*a: Any, **kw: Any) -> _RecordedStream:
            return _RecordedStream(list(fn(*a, **kw)))

        def stream_runner(*a: Any, **kw: Any) -> Iterator[Any]:
            _ensure_sync_llm_allowed(step_name, record_usage)
            recorded: _RecordedStream = cls.run_step(options, stream_inner, *a, **kw)
            _charge_llm_usage_sync(recorded.chunks, **charge_kwargs)
            yield from recorded.chunks

        return stream_runner(*args, **kwargs)

    def sync_inner(*a: Any, **kw: Any) -> Any:
        return fn(*a, **kw)

    _ensure_sync_llm_allowed(step_name, record_usage)
    result = cls.run_step(options, sync_inner, *args, **kwargs)
    _charge_llm_usage_sync(result, **charge_kwargs)
    return result


async def call_llm_async(
    cls: Any,
    fn: Callable[..., Any],
    args: Tuple[Any, ...],
    kwargs: Dict[str, Any],
    *,
    provider: str = "auto",
    input_cost_per_1m: Optional[float] = None,
    output_cost_per_1m: Optional[float] = None,
    record_usage: bool = True,
    step_options: Optional[StepOptions] = None,
    name: Optional[str] = None,
) -> Any:
    """Async variant of :func:`call_llm`.

    Sync, async, sync-generator and async-generator ``fn`` are all accepted.
    Generator functions return an async iterator after the usage is charged.
    """
    _validate_llm_options(provider, input_cost_per_1m, output_cost_per_1m, record_usage)
    if getattr(fn, "_crawlos_llm", False):
        result = fn(*args, **kwargs)
        if inspect.isawaitable(result):
            return await result
        return result
    options = _call_step_options(fn, step_options, name)
    charge_kwargs: Dict[str, Any] = {
        "provider": provider,
        "input_cost_per_1m": input_cost_per_1m,
        "output_cost_per_1m": output_cost_per_1m,
        "record_usage": record_usage,
    }

    if inspect.isasyncgenfunction(fn):

        async def async_stream_inner(*a: Any, **kw: Any) -> _RecordedAsyncStream:
            return _RecordedAsyncStream([chunk async for chunk in fn(*a, **kw)])

        recorded: _RecordedAsyncStream = await cls.run_step_async(
            options, async_stream_inner, *args, **kwargs
        )
        await _charge_llm_usage_async(recorded.chunks, **charge_kwargs)
        return _iterate_async(recorded.chunks)

    if inspect.isgeneratorfunction(fn):

        def stream_inner(*a: Any, **kw: Any) -> _RecordedStream:
            return _RecordedStream(list(fn(*a, **kw)))

        recorded = await cls.run_step_async(options, stream_inner, *args, **kwargs)
        await _charge_llm_usage_async(recorded.chunks, **charge_kwargs)
        return _iterate_async(recorded.chunks)

    if inspect.iscoroutinefunction(fn):

        async def async_inner(*a: Any, **kw: Any) -> Any:
            return await fn(*a, **kw)

        result = await cls.run_step_async(options, async_inner, *args, **kwargs)
        await _charge_llm_usage_async(result, **charge_kwargs)
        return result

    def sync_inner(*a: Any, **kw: Any) -> Any:
        return fn(*a, **kw)

    result = await cls.run_step_async(options, sync_inner, *args, **kwargs)
    await _charge_llm_usage_async(result, **charge_kwargs)
    return result
