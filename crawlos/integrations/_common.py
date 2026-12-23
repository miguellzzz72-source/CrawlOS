"""Helpers shared by the model provider adapters (OpenAI and Anthropic)."""

from __future__ import annotations

import inspect
import json
from collections.abc import Callable, Mapping
from typing import Any, Dict, List, Optional

from .._error import CRAWLOSException


def validate_model_name(model: Any) -> str:
    if not isinstance(model, str) or not model:
        raise CRAWLOSException(f"model must be a non-empty string, got {model!r}")
    return model


def validate_temperature(temperature: Any) -> Optional[float]:
    if temperature is None:
        return None
    if isinstance(temperature, bool) or not isinstance(temperature, (int, float)):
        raise CRAWLOSException(
            f"temperature must be a number or None, got {temperature!r}"
        )
    return float(temperature)


def plain_response(response: Any) -> Any:
    """Convert an SDK response object into a checkpoint-friendly plain value."""
    if isinstance(response, Mapping):
        return dict(response)
    dump = getattr(response, "model_dump", None)
    if callable(dump):
        return dump()
    return response


def parse_arguments(raw: Any, tool_name: Any) -> Dict[str, Any]:
    """Parse tool-call arguments given as a mapping or a JSON object string."""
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


def resolve_client(
    holder: List[Any], client: Any, create_client: Callable[[], Any], label: str
) -> Any:
    """Return the configured client, creating and caching one on first use.

    ``holder`` is the one-element list closed over by an adapter callable;
    ``create_client`` builds a client from the environment and is only called
    when no client was supplied, so passing a pre-configured (or fake) client
    never requires the SDK package to be installed. A ``CRAWLOSException``
    from ``create_client`` (e.g. the missing-package error) propagates as is.
    """
    if holder:
        return holder[0]
    if client is not None:
        holder.append(client)
    else:
        try:
            holder.append(create_client())
        except CRAWLOSException:
            raise
        except Exception as exc:
            raise CRAWLOSException(
                f"Could not create an {label} client: {exc}"
            ) from exc
    return holder[0]


def expect_sync_response(raw: Any, sync_name: str, async_name: str) -> Any:
    """Reject awaitable responses in a sync adapter with a clear error."""
    if inspect.isawaitable(raw):
        if inspect.iscoroutine(raw):
            raw.close()
        raise CRAWLOSException(
            f"{sync_name} received an awaitable response from its client; use "
            f"{async_name} with an async client (or pass a synchronous client)"
        )
    return raw


async def async_response(raw: Any, sync_name: str, async_name: str) -> Any:
    """Await an async client response, rejecting sync clients clearly."""
    if not inspect.isawaitable(raw):
        raise CRAWLOSException(
            f"{async_name} received a non-awaitable response from its client; "
            f"use {sync_name} with a synchronous client (or pass an async client)"
        )
    return await raw
