"""OpenAI model adapter for :meth:`CRAWLOS.run_agent`.

``openai_model("gpt-4o-mini")`` returns a ``model(messages, tools)`` callable
that calls the OpenAI Chat Completions API and can be passed straight to
``CRAWLOS.run_agent`` / ``await CRAWLOS.run_agent_async``. The model call is
still executed inside CrawlOS's durable LLM step, so its response is
checkpointed, replayed without calling OpenAI again, and its token usage is
charged to the workflow budget.

Usage::

    from crawlos import CRAWLOS
    from crawlos.integrations.openai import openai_model

    @CRAWLOS.workflow(budget={"max_tokens": 4000})
    def support_agent(ticket: str) -> str:
        model = openai_model("gpt-4o-mini")
        return CRAWLOS.run_agent(model, ticket, tools=["lookup_order"])

Requires the optional ``openai`` package (``pip install 'crawlos[openai]'``) and
the usual ``OPENAI_API_KEY`` environment variable, or a pre-configured client.
Use :func:`openai_model_async` inside async workflow bodies.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any, Dict, List, Optional

from .._error import CRAWLOSException
from ._common import (
    async_response,
    expect_sync_response,
    plain_response,
    resolve_client,
    validate_model_name,
    validate_temperature,
)

try:  # pragma: no cover - import availability depends on the optional extra
    from openai import AsyncOpenAI as _AsyncOpenAI
    from openai import OpenAI as _OpenAI
except ImportError:  # pragma: no cover - exercised only without the package
    _AsyncOpenAI = None  # type: ignore[assignment,misc]
    _OpenAI = None  # type: ignore[assignment,misc]

__all__ = ["openai_model", "openai_model_async"]


def _require_openai(*, is_async: bool) -> Any:
    cls = _AsyncOpenAI if is_async else _OpenAI
    if cls is None:
        raise CRAWLOSException(
            "The OpenAI provider adapter requires the 'openai' package. "
            "Install it with: pip install 'crawlos[openai]'"
        )
    return cls


def _normalize_tools(tools: Optional[Sequence[Any]]) -> List[Dict[str, Any]]:
    """Return tool schemas in OpenAI Chat Completions format.

    Accepts OpenAI schemas as-is and converts Anthropic-style schemas
    (``{"name", "description", "input_schema"}``) so the adapter works even
    when the caller left ``tool_style`` at its default.
    """
    normalized: List[Dict[str, Any]] = []
    for schema in tools or ():
        if not isinstance(schema, Mapping):
            raise CRAWLOSException(
                f"Tool schemas must be mappings, got {type(schema).__name__}"
            )
        if "function" in schema:
            normalized.append(dict(schema))
            continue
        if "name" in schema and ("input_schema" in schema or "parameters" in schema):
            parameters = schema.get("input_schema", schema.get("parameters"))
            function: Dict[str, Any] = {
                "name": schema["name"],
                "parameters": (
                    parameters
                    if isinstance(parameters, Mapping)
                    else {"type": "object", "properties": {}}
                ),
            }
            if schema.get("description") is not None:
                function["description"] = schema["description"]
            normalized.append({"type": "function", "function": function})
            continue
        normalized.append(dict(schema))
    return normalized


def _request_kwargs(
    model: str,
    messages: Sequence[Mapping[str, Any]],
    tools: Optional[Sequence[Any]],
    temperature: Optional[float],
    max_tokens: Optional[int],
    extra: Mapping[str, Any],
) -> Dict[str, Any]:
    kwargs: Dict[str, Any] = {
        "model": model,
        "messages": [dict(message) for message in messages],
    }
    normalized_tools = _normalize_tools(tools)
    if normalized_tools:
        kwargs["tools"] = normalized_tools
    if temperature is not None:
        kwargs["temperature"] = temperature
    if max_tokens is not None:
        kwargs["max_tokens"] = max_tokens
    kwargs.update(extra)
    return kwargs


def _validate_max_tokens(max_tokens: Any) -> Optional[int]:
    if max_tokens is None:
        return None
    if (
        isinstance(max_tokens, bool)
        or not isinstance(max_tokens, int)
        or max_tokens < 1
    ):
        raise CRAWLOSException(
            f"max_tokens must be a positive integer or None, got {max_tokens!r}"
        )
    return int(max_tokens)


def openai_model(
    model: str,
    *,
    client: Any = None,
    temperature: Optional[float] = None,
    max_tokens: Optional[int] = None,
    **request_options: Any,
) -> Callable[..., Any]:
    """Build a synchronous OpenAI model callable for ``CRAWLOS.run_agent``.

    Args:
        model: OpenAI model name (for example ``"gpt-4o-mini"``).
        client: Optional pre-configured ``openai.OpenAI`` (or compatible)
            client. When omitted, a client is created lazily on the first call
            using the standard ``OPENAI_API_KEY`` environment configuration.
        temperature: Optional sampling temperature forwarded to the API.
        max_tokens: Optional output-token cap forwarded as ``max_tokens``.
        **request_options: Extra keyword arguments forwarded to
            ``client.chat.completions.create`` (for example
            ``max_completion_tokens`` or ``response_format``).
    """
    model_name = validate_model_name(model)
    validated_temperature = validate_temperature(temperature)
    validated_max_tokens = _validate_max_tokens(max_tokens)
    holder: List[Any] = []

    def call(
        messages: Sequence[Mapping[str, Any]], tools: Optional[Sequence[Any]] = None
    ) -> Any:
        active_client = resolve_client(
            holder, client, lambda: _require_openai(is_async=False)(), "OpenAI"
        )
        kwargs = _request_kwargs(
            model_name,
            messages,
            tools,
            validated_temperature,
            validated_max_tokens,
            request_options,
        )
        raw = active_client.chat.completions.create(**kwargs)
        raw = expect_sync_response(raw, "openai_model", "openai_model_async")
        return plain_response(raw)

    return call


def openai_model_async(
    model: str,
    *,
    client: Any = None,
    temperature: Optional[float] = None,
    max_tokens: Optional[int] = None,
    **request_options: Any,
) -> Callable[..., Any]:
    """Build an asynchronous OpenAI model callable for ``run_agent_async``.

    Accepts the same options as :func:`openai_model` but awaits
    ``client.chat.completions.create``. Pass an ``openai.AsyncOpenAI`` client
    or let the adapter create one lazily from the environment.
    """
    model_name = validate_model_name(model)
    validated_temperature = validate_temperature(temperature)
    validated_max_tokens = _validate_max_tokens(max_tokens)
    holder: List[Any] = []

    async def call(
        messages: Sequence[Mapping[str, Any]], tools: Optional[Sequence[Any]] = None
    ) -> Any:
        active_client = resolve_client(
            holder, client, lambda: _require_openai(is_async=True)(), "OpenAI"
        )
        kwargs = _request_kwargs(
            model_name,
            messages,
            tools,
            validated_temperature,
            validated_max_tokens,
            request_options,
        )
        raw = active_client.chat.completions.create(**kwargs)
        response = await async_response(raw, "openai_model", "openai_model_async")
        return plain_response(response)

    return call
