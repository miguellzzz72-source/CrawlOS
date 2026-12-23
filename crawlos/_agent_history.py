"""Conversation-history validation and normalization for the agent loop.

Kept separate from ``_agent_loop`` so the loop module stays focused on step
orchestration. History uses OpenAI chat message format with string content,
which is the shape produced by ``run_agent`` and ``run_agent_async``.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any, Dict, List, Optional, Set

from ._error import CRAWLOSException

_HISTORY_ROLES = ("system", "user", "assistant", "tool")


def parse_tool_arguments(value: Any, tool_name: str) -> Dict[str, Any]:
    if value is None:
        return {}
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return {}
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError as exc:
            raise CRAWLOSException(
                f"Invalid JSON arguments for tool {tool_name!r}: {value!r}"
            ) from exc
        if not isinstance(parsed, Mapping):
            raise CRAWLOSException(
                f"Arguments for tool {tool_name!r} must be a JSON object, "
                f"got {type(parsed).__name__}"
            )
        return dict(parsed)
    raise CRAWLOSException(
        f"Unsupported arguments type for tool {tool_name!r}: " f"{type(value).__name__}"
    )


def _copy_history_content(value: Any, *, where: str, allow_none: bool = False) -> Any:
    if value is None and allow_none:
        return None
    if isinstance(value, str):
        return value
    raise CRAWLOSException(f"{where} content must be a string")


def _normalize_history_tool_call(raw: Any, *, where: str) -> Dict[str, Any]:
    if not isinstance(raw, Mapping):
        raise CRAWLOSException(f"{where} must be a mapping, got {type(raw).__name__}")
    call_id = raw.get("id")
    if not isinstance(call_id, str) or not call_id:
        raise CRAWLOSException(f"{where} must have a non-empty string 'id'")
    function = raw.get("function")
    if isinstance(function, Mapping):
        name = function.get("name")
        arguments = function.get("arguments")
    else:
        name = raw.get("name")
        arguments = raw.get("arguments")
    if not isinstance(name, str) or not name:
        raise CRAWLOSException(f"{where} must have a valid function name")
    parsed = parse_tool_arguments(arguments, name)
    return {
        "id": call_id,
        "type": "function",
        "function": {
            "name": name,
            "arguments": json.dumps(parsed, default=str, ensure_ascii=False),
        },
    }


def normalize_history(
    history: Any, system_prompt: Optional[str]
) -> List[Dict[str, Any]]:
    """Validate and copy prior conversation messages (OpenAI chat format).

    Accepts the ``messages`` list returned in an :class:`AgentResult` as well
    as hand-written transcripts. Content must be a string (or ``None`` for an
    assistant message with ``tool_calls``). Each message is copied and
    normalized to the canonical shape produced by the loop, so the caller's
    objects are never mutated. When ``system_prompt`` is given, a leading
    system message in ``history`` is dropped and replaced by ``system_prompt``.
    """
    if history is None:
        return []
    if isinstance(history, (str, bytes, Mapping)):
        raise CRAWLOSException(
            "history must be an iterable of message mappings, not "
            f"{type(history).__name__}"
        )
    try:
        items = list(history)
    except TypeError as exc:
        raise CRAWLOSException(
            "history must be an iterable of message mappings, not "
            f"{type(history).__name__}"
        ) from exc
    messages: List[Dict[str, Any]] = []
    pending: Set[str] = set()
    seen_ids: Set[str] = set()
    for index, raw in enumerate(items):
        where = f"history[{index}]"
        if not isinstance(raw, Mapping):
            raise CRAWLOSException(
                f"{where} must be a message mapping, got {type(raw).__name__}"
            )
        role = raw.get("role")
        if role not in _HISTORY_ROLES:
            raise CRAWLOSException(
                f"{where} has invalid role {role!r}; expected 'system', "
                "'user', 'assistant' or 'tool'"
            )
        if pending and role != "tool":
            missing = ", ".join(sorted(pending))
            raise CRAWLOSException(
                f"{where} appears before the tool result(s) for call id(s) "
                f"{missing}"
            )
        if role == "system":
            if index != 0:
                raise CRAWLOSException(
                    f"{where} is a system message; system messages are only "
                    "supported as the first message of history, use "
                    "system_prompt instead"
                )
            content = raw.get("content")
            if not isinstance(content, str):
                raise CRAWLOSException(f"{where} system content must be a string")
            if not system_prompt:
                messages.append({"role": "system", "content": content})
            continue
        if role == "user":
            content = _copy_history_content(
                raw.get("content"), where=f"{where} user message"
            )
            messages.append({"role": "user", "content": content})
            continue
        if role == "assistant":
            raw_calls = raw.get("tool_calls")
            if raw_calls is None and raw.get("content") is None:
                raise CRAWLOSException(
                    f"{where} assistant message must include 'content' or "
                    "'tool_calls'"
                )
            content = _copy_history_content(
                raw.get("content"),
                where=f"{where} assistant message",
                allow_none=True,
            )
            if raw_calls is None:
                messages.append({"role": "assistant", "content": content})
                continue
            if not isinstance(raw_calls, (list, tuple)) or not raw_calls:
                raise CRAWLOSException(
                    f"{where} assistant 'tool_calls' must be a non-empty list"
                )
            normalized_calls: List[Dict[str, Any]] = []
            for call_index, raw_call in enumerate(raw_calls):
                call = _normalize_history_tool_call(
                    raw_call, where=f"{where}.tool_calls[{call_index}]"
                )
                if call["id"] in seen_ids:
                    raise CRAWLOSException(
                        f"{where} reuses tool call id {call['id']!r}; call ids "
                        "must be unique across the conversation"
                    )
                seen_ids.add(call["id"])
                pending.add(call["id"])
                normalized_calls.append(call)
            messages.append(
                {
                    "role": "assistant",
                    "content": content,
                    "tool_calls": normalized_calls,
                }
            )
            continue
        # role == "tool"
        call_id = raw.get("tool_call_id")
        if not isinstance(call_id, str) or not call_id:
            raise CRAWLOSException(
                f"{where} tool message must have a non-empty string 'tool_call_id'"
            )
        if call_id not in pending:
            raise CRAWLOSException(
                f"{where} is a tool result for call id {call_id!r}, which does "
                "not match a pending assistant tool call"
            )
        pending.discard(call_id)
        content = _copy_history_content(
            raw.get("content"), where=f"{where} tool message"
        )
        message: Dict[str, Any] = {
            "role": "tool",
            "tool_call_id": call_id,
            "content": content,
        }
        name = raw.get("name")
        if name is not None:
            if not isinstance(name, str) or not name:
                raise CRAWLOSException(
                    f"{where} tool 'name' must be a non-empty string"
                )
            message["name"] = name
        messages.append(message)
    if pending:
        missing = ", ".join(sorted(pending))
        raise CRAWLOSException(
            f"history ends with unresolved tool call(s) {missing}; provide the "
            "matching tool result messages"
        )
    return messages


def history_call_ids(messages: Sequence[Mapping[str, Any]]) -> Set[str]:
    """Collect every assistant tool call id present in a message sequence."""
    ids: Set[str] = set()
    for message in messages:
        calls = message.get("tool_calls")
        if isinstance(calls, (list, tuple)):
            for call in calls:
                if isinstance(call, Mapping):
                    call_id = call.get("id")
                    if isinstance(call_id, str):
                        ids.add(call_id)
    return ids
