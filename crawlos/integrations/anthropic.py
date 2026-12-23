"""Anthropic model adapter for :meth:`CRAWLOS.run_agent`.

``anthropic_model("claude-3-5-sonnet-latest")`` returns a
``model(messages, tools)`` callable that calls the Anthropic Messages API and
can be passed straight to ``CRAWLOS.run_agent`` / ``await
CRAWLOS.run_agent_async``. The model call is still executed inside CrawlOS's
durable LLM step, so its response is checkpointed, replayed without calling
Anthropic again, and its token usage is charged to the workflow budget.

Usage::

    from crawlos import CRAWLOS
    from crawlos.integrations.anthropic import anthropic_model

    @CRAWLOS.workflow(budget={"max_tokens": 4000})
    def support_agent(ticket: str) -> str:
        model = anthropic_model("claude-3-5-sonnet-latest")
        return CRAWLOS.run_agent(
            model, ticket, tools=["lookup_order"], tool_style="anthropic"
        )

The adapter converts CrawlOS's OpenAI-style conversation transcript into
Anthropic ``tool_use`` / ``tool_result`` content blocks and lifts the system
message into Anthropic's top-level ``system`` parameter, so the same tool
definitions and agent loop work with either provider. Requires the optional
``anthropic`` package (``pip install anthropic``) and either a pre-configured
client or the usual ``ANTHROPIC_API_KEY`` environment variable. Use
:func:`anthropic_model_async` inside async workflow bodies.
"""

from __future__ import annotations

import inspect
import json
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Dict, List, Optional, Tuple

from .._error import CRAWLOSException

try:  # pragma: no cover - import availability depends on the optional extra
    from anthropic import Anthropic as _Anthropic
    from anthropic import AsyncAnthropic as _AsyncAnthropic
except ImportError:  # pragma: no cover - exercised only without the package
    _Anthropic = None  # type: ignore[assignment,misc]
    _AsyncAnthropic = None  # type: ignore[assignment,misc]

__all__ = ["anthropic_model", "anthropic_model_async", "to_anthropic_messages"]


def _require_anthropic(*, is_async: bool) -> Any:
    cls = _AsyncAnthropic if is_async else _Anthropic
    if cls is None:
        raise CRAWLOSException(
            "The Anthropic provider adapter requires the 'anthropic' package. "
            "Install it with: pip install anthropic"
        )
    return cls


def _validate_model_name(model: Any) -> str:
    if not isinstance(model, str) or not model:
        raise CRAWLOSException(f"model must be a non-empty string, got {model!r}")
    return model


def _validate_temperature(temperature: Any) -> Optional[float]:
    if temperature is None:
        return None
    if isinstance(temperature, bool) or not isinstance(temperature, (int, float)):
        raise CRAWLOSException(
            f"temperature must be a number or None, got {temperature!r}"
        )
    return float(temperature)


def _validate_max_tokens(max_tokens: Any) -> int:
    if (
        isinstance(max_tokens, bool)
        or not isinstance(max_tokens, int)
        or max_tokens < 1
    ):
        raise CRAWLOSException(
            f"max_tokens must be a positive integer, got {max_tokens!r}"
        )
    return int(max_tokens)


def _normalize_tools(tools: Optional[Sequence[Any]]) -> List[Dict[str, Any]]:
    """Return tool schemas in Anthropic Messages format.

    Accepts Anthropic schemas as-is and converts OpenAI Chat Completions
    schemas (``{"type": "function", "function": {...}}``) so the adapter works
    even when the caller left ``tool_style`` at its default.
    """
    normalized: List[Dict[str, Any]] = []
    for schema in tools or ():
        if not isinstance(schema, Mapping):
            raise CRAWLOSException(
                f"Tool schemas must be mappings, got {type(schema).__name__}"
            )
        function = schema.get("function")
        if isinstance(function, Mapping):
            converted: Dict[str, Any] = {
                "name": function.get("name"),
                "input_schema": function.get("parameters")
                or {"type": "object", "properties": {}},
            }
            if function.get("description") is not None:
                converted["description"] = function["description"]
            normalized.append(converted)
            continue
        normalized.append(dict(schema))
    return normalized


def _plain_response(response: Any) -> Any:
    """Convert an SDK response object into a checkpoint-friendly plain value."""
    if isinstance(response, Mapping):
        return dict(response)
    dump = getattr(response, "model_dump", None)
    if callable(dump):
        return dump()
    return response


def _parse_arguments(raw: Any, tool_name: Any) -> Dict[str, Any]:
    if raw is None:
        return {}
    if isinstance(raw, Mapping):
        return dict(raw)
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return {}
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError as exc:
            raise CRAWLOSException(
                f"Invalid JSON arguments for tool {tool_name!r}: {raw!r}"
            ) from exc
        if not isinstance(parsed, Mapping):
            raise CRAWLOSException(
                f"Arguments for tool {tool_name!r} must be a JSON object, "
                f"got {type(parsed).__name__}"
            )
        return dict(parsed)
    raise CRAWLOSException(
        f"Unsupported arguments type for tool {tool_name!r}: " f"{type(raw).__name__}"
    )


def to_anthropic_messages(
    messages: Sequence[Mapping[str, Any]],
) -> Tuple[Optional[str], List[Dict[str, Any]]]:
    """Convert a CrawlOS/OpenAI-style message list into Anthropic Messages.

    Returns ``(system, messages)`` where ``system`` collects any ``system``
    role messages (Anthropic takes the system prompt as a top-level argument)
    and ``messages`` uses Anthropic content blocks: assistant ``tool_calls``
    become ``tool_use`` blocks, and consecutive ``tool`` results are merged
    into a single ``user`` message containing ``tool_result`` blocks.
    """
    system_parts: List[str] = []
    converted: List[Dict[str, Any]] = []

    for message in messages:
        if not isinstance(message, Mapping):
            raise CRAWLOSException(
                f"Messages must be mappings, got {type(message).__name__}"
            )
        role = message.get("role")
        content = message.get("content")

        if role == "system":
            if content:
                system_parts.append(str(content))
            continue

        if role == "user":
            if (
                converted
                and converted[-1]["role"] == "user"
                and isinstance(converted[-1]["content"], str)
                and isinstance(content, str)
            ):
                previous = converted[-1]["content"]
                converted[-1]["content"] = (
                    f"{previous}\n\n{content}" if previous else content
                )
            else:
                converted.append(
                    {
                        "role": "user",
                        "content": content if content is not None else "",
                    }
                )
            continue

        if role == "assistant":
            tool_calls = message.get("tool_calls")
            if not tool_calls:
                text = "" if content is None else str(content)
                if (
                    converted
                    and converted[-1]["role"] == "assistant"
                    and isinstance(converted[-1]["content"], str)
                ):
                    previous_text = converted[-1]["content"]
                    converted[-1]["content"] = (
                        f"{previous_text}\n\n{text}" if previous_text else text
                    )
                else:
                    converted.append({"role": "assistant", "content": text})
                continue
            if not isinstance(tool_calls, (list, tuple)):
                raise CRAWLOSException("Assistant 'tool_calls' must be a list")
            blocks: List[Dict[str, Any]] = []
            if content:
                blocks.append({"type": "text", "text": str(content)})
            for index, tool_call in enumerate(tool_calls):
                if not isinstance(tool_call, Mapping):
                    raise CRAWLOSException(
                        f"Tool call must be a mapping, got {type(tool_call).__name__}"
                    )
                function = tool_call.get("function")
                if not isinstance(function, Mapping):
                    raise CRAWLOSException("Tool call is missing a 'function' mapping")
                name = function.get("name")
                if not isinstance(name, str) or not name:
                    raise CRAWLOSException(
                        f"Tool call is missing a valid name: {tool_call!r}"
                    )
                call_id = tool_call.get("id")
                if not isinstance(call_id, str) or not call_id:
                    call_id = f"tool_{index}"
                blocks.append(
                    {
                        "type": "tool_use",
                        "id": call_id,
                        "name": name,
                        "input": _parse_arguments(function.get("arguments"), name),
                    }
                )
            converted.append({"role": "assistant", "content": blocks})
            continue

        if role == "tool":
            result_content = (
                content
                if isinstance(content, str)
                else json.dumps(content, default=str, ensure_ascii=False)
            )
            block = {
                "type": "tool_result",
                "tool_use_id": message.get("tool_call_id"),
                "content": result_content,
            }
            if (
                converted
                and converted[-1]["role"] == "user"
                and isinstance(converted[-1]["content"], list)
            ):
                converted[-1]["content"].append(block)
            else:
                converted.append({"role": "user", "content": [block]})
            continue

        raise CRAWLOSException(f"Unsupported message role {role!r}")

    system = "\n\n".join(part for part in system_parts if part) or None
    return system, converted


def _request_kwargs(
    model: str,
    messages: Sequence[Mapping[str, Any]],
    tools: Optional[Sequence[Any]],
    max_tokens: int,
    temperature: Optional[float],
    extra: Mapping[str, Any],
) -> Dict[str, Any]:
    system, converted = to_anthropic_messages(messages)
    kwargs: Dict[str, Any] = {
        "model": model,
        "messages": converted,
        "max_tokens": max_tokens,
    }
    if system:
        kwargs["system"] = system
    normalized_tools = _normalize_tools(tools)
    if normalized_tools:
        kwargs["tools"] = normalized_tools
    if temperature is not None:
        kwargs["temperature"] = temperature
    kwargs.update(extra)
    return kwargs


def anthropic_model(
    model: str,
    *,
    client: Any = None,
    max_tokens: int = 4096,
    temperature: Optional[float] = None,
    **request_options: Any,
) -> Callable[..., Any]:
    """Build a synchronous Anthropic model callable for ``CRAWLOS.run_agent``.

    Args:
        model: Anthropic model name (for example
            ``"claude-3-5-sonnet-latest"``).
        client: Optional pre-configured ``anthropic.Anthropic`` (or compatible)
            client. When omitted, a client is created lazily on the first call
            using the standard ``ANTHROPIC_API_KEY`` environment configuration.
        max_tokens: Required by Anthropic; defaults to 4096.
        temperature: Optional sampling temperature forwarded to the API.
        **request_options: Extra keyword arguments forwarded to
            ``client.messages.create``.
    """
    model_name = _validate_model_name(model)
    validated_max_tokens = _validate_max_tokens(max_tokens)
    validated_temperature = _validate_temperature(temperature)
    holder: List[Any] = []

    def call(
        messages: Sequence[Mapping[str, Any]], tools: Optional[Sequence[Any]] = None
    ) -> Any:
        if not holder:
            if client is not None:
                holder.append(client)
            else:
                client_cls = _require_anthropic(is_async=False)
                try:
                    holder.append(client_cls())
                except Exception as exc:
                    raise CRAWLOSException(
                        f"Could not create an Anthropic client: {exc}"
                    ) from exc
        kwargs = _request_kwargs(
            model_name,
            messages,
            tools,
            validated_max_tokens,
            validated_temperature,
            request_options,
        )
        raw = holder[0].messages.create(**kwargs)
        if inspect.isawaitable(raw):
            if inspect.iscoroutine(raw):
                raw.close()
            raise CRAWLOSException(
                "anthropic_model received an awaitable response from its "
                "client; use anthropic_model_async with an AsyncAnthropic "
                "client (or pass a synchronous Anthropic client)"
            )
        return _plain_response(raw)

    return call


def anthropic_model_async(
    model: str,
    *,
    client: Any = None,
    max_tokens: int = 4096,
    temperature: Optional[float] = None,
    **request_options: Any,
) -> Callable[..., Any]:
    """Build an asynchronous Anthropic model callable for ``run_agent_async``.

    Accepts the same options as :func:`anthropic_model` but awaits
    ``client.messages.create``. Pass an ``anthropic.AsyncAnthropic`` client or
    let the adapter create one lazily from the environment.
    """
    model_name = _validate_model_name(model)
    validated_max_tokens = _validate_max_tokens(max_tokens)
    validated_temperature = _validate_temperature(temperature)
    holder: List[Any] = []

    async def call(
        messages: Sequence[Mapping[str, Any]], tools: Optional[Sequence[Any]] = None
    ) -> Any:
        if not holder:
            if client is not None:
                holder.append(client)
            else:
                client_cls = _require_anthropic(is_async=True)
                try:
                    holder.append(client_cls())
                except Exception as exc:
                    raise CRAWLOSException(
                        f"Could not create an Anthropic client: {exc}"
                    ) from exc
        kwargs = _request_kwargs(
            model_name,
            messages,
            tools,
            validated_max_tokens,
            validated_temperature,
            request_options,
        )
        raw = holder[0].messages.create(**kwargs)
        if not inspect.isawaitable(raw):
            raise CRAWLOSException(
                "anthropic_model_async received a non-awaitable response from "
                "its client; use anthropic_model with a synchronous Anthropic "
                "client (or pass an AsyncAnthropic client)"
            )
        response = await raw
        return _plain_response(response)

    return call
