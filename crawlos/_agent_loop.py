"""Durable, model-agnostic agent loop.

``CRAWLOS.run_agent()`` runs a tool-calling loop inside a workflow: every model
call goes through the durable LLM primitive (checkpointed and charged to the
run's budget) and every tool call goes through ``CRAWLOS.call_tool()``
(checkpointed and counted against ``max_tool_calls``). A crash at any point
replays the workflow without calling the model or the tools again, and
``approve_tools`` gates sensitive tool calls behind ``CRAWLOS.await_approval``.

The loop is model-agnostic: ``model`` is any callable receiving
``(messages, tools)`` and returning a response. Normalized dicts, OpenAI Chat
Completions, OpenAI Responses API outputs and Anthropic Messages are understood
by :func:`parse_agent_turn`.
"""

from __future__ import annotations

import asyncio
import copy
import json
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple

from ._error import CRAWLOSBudgetExceededError, CRAWLOSException

DEFAULT_MAX_STEPS = 10
DEFAULT_STEP_NAME = "agent"
_TOOL_ERROR_POLICIES = ("return", "raise")
_APPROVAL_TIMEOUT_POLICIES = ("deny", "raise")
_HISTORY_ROLES = ("system", "user", "assistant", "tool")


@dataclass
class AgentToolCall:
    """One tool call requested by the model."""

    name: str
    arguments: Dict[str, Any] = field(default_factory=dict)
    id: Optional[str] = None


@dataclass
class AgentTurn:
    """A normalized model turn: either tool calls or a final answer."""

    content: Any = None
    tool_calls: List[AgentToolCall] = field(default_factory=list)


@dataclass
class AgentResult:
    """The outcome of :func:`run_agent` when ``return_transcript=True``.

    ``messages`` is the full OpenAI-format transcript of the run (including the
    system message, if any). Pass it back as ``history`` to the next
    :func:`run_agent` call to continue the same conversation.
    """

    output: Any
    messages: List[Dict[str, Any]]
    steps: int
    tool_calls: int


# ---------------------------------------------------------------------------
# Response parsing
# ---------------------------------------------------------------------------


def _content_or_none(value: Any) -> Any:
    if value is None or isinstance(value, str):
        return value
    return str(value)


def _parse_arguments(value: Any, tool_name: str) -> Dict[str, Any]:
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


def _parse_tool_call(raw: Any) -> AgentToolCall:
    if isinstance(raw, Mapping):
        fn = raw.get("function")
        if isinstance(fn, Mapping):
            name = fn.get("name")
            arguments = fn.get("arguments")
        elif isinstance(fn, str):
            name = fn
            arguments = raw.get("arguments", raw.get("input"))
        else:
            name = raw.get("name")
            arguments = raw.get("arguments", raw.get("input", raw.get("args")))
        call_id = raw.get("call_id") or raw.get("id")
    else:
        fn = getattr(raw, "function", None)
        if fn is not None and not isinstance(fn, str):
            name = getattr(fn, "name", None)
            arguments = getattr(fn, "arguments", None)
        elif isinstance(fn, str):
            name = fn
            arguments = getattr(raw, "arguments", None)
        else:
            name = getattr(raw, "name", None)
            arguments = getattr(raw, "arguments", None)
            if arguments is None:
                arguments = getattr(raw, "input", None)
        call_id = getattr(raw, "call_id", None) or getattr(raw, "id", None)
    if not isinstance(name, str) or not name:
        raise CRAWLOSException(f"Tool call is missing a valid name: {raw!r}")
    if call_id is not None and not isinstance(call_id, str):
        call_id = str(call_id)
    return AgentToolCall(
        name=name,
        arguments=_parse_arguments(arguments, name),
        id=call_id,
    )


def _turn_from_blocks(blocks: Iterable[Any]) -> AgentTurn:
    texts: List[str] = []
    calls: List[AgentToolCall] = []
    for block in blocks:
        if isinstance(block, str):
            texts.append(block)
            continue
        block_type = (
            block.get("type")
            if isinstance(block, Mapping)
            else getattr(block, "type", None)
        )
        if block_type in ("tool_use", "tool_call", "function_call"):
            calls.append(_parse_tool_call(block))
            continue
        if block_type in ("text", "output_text", "input_text"):
            text = (
                block.get("text")
                if isinstance(block, Mapping)
                else getattr(block, "text", None)
            )
            if isinstance(text, str):
                texts.append(text)
            continue
        if block_type == "message":
            inner = (
                block.get("content")
                if isinstance(block, Mapping)
                else getattr(block, "content", None)
            )
            if isinstance(inner, (list, tuple)):
                inner_turn = _turn_from_blocks(inner)
                calls.extend(inner_turn.tool_calls)
                if isinstance(inner_turn.content, str):
                    texts.append(inner_turn.content)
            elif isinstance(inner, str):
                texts.append(inner)
            continue
        # Thinking/reasoning and unknown blocks are ignored.
    content: Any = "".join(texts) if texts else None
    return AgentTurn(content=content, tool_calls=calls)


def _turn_from_output_items(items: Iterable[Any]) -> AgentTurn:
    texts: List[str] = []
    calls: List[AgentToolCall] = []
    for item in items:
        item_type = (
            item.get("type")
            if isinstance(item, Mapping)
            else getattr(item, "type", None)
        )
        if item_type in ("function_call", "tool_call"):
            calls.append(_parse_tool_call(item))
            continue
        if item_type == "message":
            inner = (
                item.get("content")
                if isinstance(item, Mapping)
                else getattr(item, "content", None)
            )
            if isinstance(inner, (list, tuple)):
                inner_turn = _turn_from_blocks(inner)
                calls.extend(inner_turn.tool_calls)
                if isinstance(inner_turn.content, str):
                    texts.append(inner_turn.content)
            elif isinstance(inner, str):
                texts.append(inner)
            continue
        if item_type in ("output_text", "text"):
            text = (
                item.get("text")
                if isinstance(item, Mapping)
                else getattr(item, "text", None)
            )
            if isinstance(text, str):
                texts.append(text)
    content: Any = "".join(texts) if texts else None
    return AgentTurn(content=content, tool_calls=calls)


def _turn_from_content_and_calls(content: Any, calls: Any) -> AgentTurn:
    if isinstance(content, (list, tuple)):
        turn = _turn_from_blocks(content)
    else:
        turn = AgentTurn(content=_content_or_none(content))
    if calls is not None:
        if not isinstance(calls, (list, tuple)):
            raise CRAWLOSException("Model response 'tool_calls' must be a list")
        turn.tool_calls.extend(_parse_tool_call(call) for call in calls)
    return turn


def _parse_message(message: Any) -> AgentTurn:
    if isinstance(message, Mapping):
        content = message.get("content")
        calls = message.get("tool_calls")
        return _turn_from_content_and_calls(content, calls)
    content = getattr(message, "content", None)
    calls = getattr(message, "tool_calls", None)
    return _turn_from_content_and_calls(content, calls)


def _parse_mapping_turn(data: Mapping[str, Any]) -> AgentTurn:
    if "choices" in data:
        choices = data["choices"]
        if not isinstance(choices, (list, tuple)) or not choices:
            raise CRAWLOSException("Model response 'choices' is empty or invalid")
        choice = choices[0]
        message = (
            choice.get("message", choice) if isinstance(choice, Mapping) else choice
        )
        return _parse_message(message)
    if "output" in data and isinstance(data["output"], (list, tuple)):
        return _turn_from_output_items(data["output"])
    if "tool_calls" in data or "tool_call" in data:
        calls = data.get("tool_calls")
        if calls is None and data.get("tool_call") is not None:
            calls = [data["tool_call"]]
        return _turn_from_content_and_calls(data.get("content"), calls)
    for key in ("final", "answer"):
        if key in data:
            return AgentTurn(content=data[key])
    if "content" in data:
        content = data["content"]
        if isinstance(content, (list, tuple)):
            return _turn_from_blocks(content)
        return AgentTurn(content=content)
    if "message" in data and data["message"] is not None:
        return _parse_message(data["message"])
    raise CRAWLOSException(
        "Cannot interpret model response as an agent turn: expected "
        "'tool_calls', 'final'/'content', OpenAI 'choices', or Anthropic "
        "content blocks"
    )


def _parse_object_turn(response: Any) -> AgentTurn:
    choices = getattr(response, "choices", None)
    if isinstance(choices, (list, tuple)):
        if not choices:
            raise CRAWLOSException("Model response 'choices' is empty or invalid")
        choice = choices[0]
        message = getattr(choice, "message", choice)
        return _parse_message(message)
    output = getattr(response, "output", None)
    if isinstance(output, (list, tuple)):
        return _turn_from_output_items(output)
    content = getattr(response, "content", None)
    calls = getattr(response, "tool_calls", None)
    if isinstance(content, (list, tuple)) or calls is not None:
        return _turn_from_content_and_calls(content, calls)
    if isinstance(content, str):
        return AgentTurn(content=content)
    raise CRAWLOSException(
        f"Cannot interpret model response of type {type(response).__name__}; "
        "return a string, a mapping with 'tool_calls'/'final', an OpenAI or "
        "Anthropic response object, or an AgentTurn"
    )


def parse_agent_turn(response: Any) -> AgentTurn:
    """Normalize a model response into an :class:`AgentTurn`.

    Accepted shapes:

    - :class:`AgentTurn` (returned as is) or a plain string (final answer).
    - Normalized dicts: ``{"tool_calls": [{"name", "arguments", "id"}]}``,
      ``{"tool_call": {...}}``, ``{"final": ...}``, ``{"answer": ...}`` or
      ``{"content": ...}``. ``arguments`` may be a dict or a JSON string.
    - OpenAI Chat Completions dicts/objects (``choices[0].message`` with
      ``content`` and ``tool_calls[].function``).
    - OpenAI Responses API dicts/objects (``output`` items with
      ``type == "function_call"`` or ``type == "message"``).
    - Anthropic Messages dicts/objects (``content`` blocks with
      ``type == "tool_use"`` / ``type == "text"``) or a bare block list.

    Tool call arguments that are JSON strings are parsed into dicts. Malformed
    responses raise :class:`CRAWLOSException`.
    """
    if isinstance(response, AgentTurn):
        return response
    if isinstance(response, str):
        return AgentTurn(content=response)
    if response is None:
        raise CRAWLOSException(
            "Model returned None; expected a string, mapping, response object "
            "or AgentTurn"
        )
    if isinstance(response, (list, tuple)):
        return _turn_from_blocks(response)
    if isinstance(response, Mapping):
        return _parse_mapping_turn(response)
    return _parse_object_turn(response)


# ---------------------------------------------------------------------------
# Loop helpers
# ---------------------------------------------------------------------------


def _validate_options(
    prompt: Any,
    system_prompt: Any,
    tool_style: str,
    max_steps: Any,
    parallel_tool_calls: Any,
    approval_timeout_seconds: Any,
    approval_on_timeout: str,
    on_tool_error: str,
    step_name: Any,
    max_tool_result_chars: Any,
) -> None:
    if not isinstance(prompt, str):
        raise CRAWLOSException(f"prompt must be a string, got {prompt!r}")
    if system_prompt is not None and not isinstance(system_prompt, str):
        raise CRAWLOSException(
            f"system_prompt must be a string or None, got {system_prompt!r}"
        )
    if tool_style not in ("openai", "anthropic"):
        raise CRAWLOSException(
            f"Unknown tool schema style {tool_style!r}; expected 'openai' or 'anthropic'"
        )
    if isinstance(max_steps, bool) or not isinstance(max_steps, int) or max_steps < 1:
        raise CRAWLOSException(f"max_steps must be an integer >= 1, got {max_steps!r}")
    if not isinstance(parallel_tool_calls, bool):
        raise CRAWLOSException(
            "parallel_tool_calls must be a bool, " f"got {parallel_tool_calls!r}"
        )
    if isinstance(approval_timeout_seconds, bool) or not isinstance(
        approval_timeout_seconds, (int, float)
    ):
        raise CRAWLOSException(
            "approval_timeout_seconds must be a number, "
            f"got {approval_timeout_seconds!r}"
        )
    if approval_timeout_seconds <= 0:
        raise CRAWLOSException(
            "approval_timeout_seconds must be positive, "
            f"got {approval_timeout_seconds!r}"
        )
    if approval_on_timeout not in _APPROVAL_TIMEOUT_POLICIES:
        raise CRAWLOSException(
            "approval_on_timeout must be 'deny' or 'raise', "
            f"got {approval_on_timeout!r}"
        )
    if on_tool_error not in _TOOL_ERROR_POLICIES:
        raise CRAWLOSException(
            f"on_tool_error must be 'return' or 'raise', got {on_tool_error!r}"
        )
    if not isinstance(step_name, str) or not step_name:
        raise CRAWLOSException(
            f"step_name must be a non-empty string, got {step_name!r}"
        )
    if max_tool_result_chars is not None and (
        isinstance(max_tool_result_chars, bool)
        or not isinstance(max_tool_result_chars, int)
        or max_tool_result_chars < 1
    ):
        raise CRAWLOSException(
            "max_tool_result_chars must be a positive integer or None, "
            f"got {max_tool_result_chars!r}"
        )


def _schema_name(schema: Mapping[str, Any], style: str) -> Optional[str]:
    if style == "openai":
        function = schema.get("function")
        if isinstance(function, Mapping):
            name = function.get("name")
            return name if isinstance(name, str) else None
        return None
    name = schema.get("name")
    return name if isinstance(name, str) else None


def _select_tools(
    cls: Any, tools: Optional[Iterable[str]], tool_style: str
) -> Tuple[List[str], List[Dict[str, Any]]]:
    schemas = cls.tool_schemas(tool_style)
    by_name: Dict[str, Dict[str, Any]] = {}
    for schema in schemas:
        name = _schema_name(schema, tool_style)
        if name is not None:
            by_name[name] = schema
    if tools is None:
        selected = sorted(by_name)
    else:
        if isinstance(tools, str):
            raise CRAWLOSException(
                "tools must be an iterable of tool names, not a string"
            )
        selected = []
        for name in tools:
            if not isinstance(name, str) or not name:
                raise CRAWLOSException(
                    f"Tool names must be non-empty strings, got {name!r}"
                )
            if name not in by_name:
                known = ", ".join(sorted(by_name)) or "(none)"
                raise CRAWLOSException(
                    f"Unknown tool {name!r}. Registered tools: {known}"
                )
            if name not in selected:
                selected.append(name)
    return selected, [by_name[name] for name in selected]


def _normalize_approve_tools(
    approve_tools: Optional[Iterable[str]], selected: Sequence[str]
) -> Set[str]:
    if approve_tools is None:
        return set()
    if isinstance(approve_tools, str):
        raise CRAWLOSException(
            "approve_tools must be an iterable of tool names, not a string"
        )
    selected_set = set(selected)
    result: Set[str] = set()
    for name in approve_tools:
        if not isinstance(name, str) or not name:
            raise CRAWLOSException(
                f"Tool names must be non-empty strings, got {name!r}"
            )
        if name not in selected_set:
            known = ", ".join(selected) or "(none)"
            raise CRAWLOSException(
                f"approve_tools contains {name!r}, which is not one of the "
                f"exposed tools: {known}"
            )
        result.add(name)
    return result


def _tool_result_content(result: Any, max_chars: Optional[int]) -> str:
    try:
        text = json.dumps(result, default=str, ensure_ascii=False)
    except (TypeError, ValueError):
        text = str(result)
    if max_chars is not None and len(text) > max_chars:
        text = text[:max_chars] + "... [truncated]"
    return text


def _assistant_tool_message(turn: AgentTurn, call_ids: Sequence[str]) -> Dict[str, Any]:
    tool_calls: List[Dict[str, Any]] = []
    for call_id, call in zip(call_ids, turn.tool_calls):
        tool_calls.append(
            {
                "id": call_id,
                "type": "function",
                "function": {
                    "name": call.name,
                    "arguments": json.dumps(
                        call.arguments, default=str, ensure_ascii=False
                    ),
                },
            }
        )
    return {"role": "assistant", "content": turn.content, "tool_calls": tool_calls}


def _call_ids(
    step_name: str,
    step: int,
    turn: AgentTurn,
    used_ids: Optional[Set[str]] = None,
) -> List[str]:
    """Pick call ids for one model turn, keeping them unique across the run.

    Model-provided ids are kept unless they collide with an id already used in
    the conversation (for example a previous turn in ``history`` or an earlier
    call in the same turn); colliding calls get a deterministic generated id.
    """
    ids: List[str] = []
    for index, call in enumerate(turn.tool_calls):
        candidate = call.id
        if not candidate or (used_ids is not None and candidate in used_ids):
            base = f"{step_name}-call-{step}-{index}"
            candidate = base
            suffix = 1
            while used_ids is not None and candidate in used_ids:
                candidate = f"{base}-{suffix}"
                suffix += 1
        ids.append(candidate)
        if used_ids is not None:
            used_ids.add(candidate)
    return ids


def _history_call_ids(messages: Sequence[Mapping[str, Any]]) -> Set[str]:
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


def _approval_topic(step_name: str, step: int, index: int, tool_name: str) -> str:
    return f"{step_name}.tool.{tool_name}.{step}.{index}"


def _approval_prompt(call: AgentToolCall) -> str:
    arguments = json.dumps(call.arguments, default=str, ensure_ascii=False)
    return f"Approve tool call {call.name}({arguments})?"


def _unknown_tool_message(
    name: str, selected: Sequence[str], max_chars: Optional[int]
) -> str:
    known = ", ".join(selected) or "(none)"
    return _tool_result_content(
        {"error": f"Unknown tool {name!r}. Available tools: {known}"}, max_chars
    )


def _rejected_tool_message(name: str, max_chars: Optional[int]) -> str:
    return _tool_result_content(
        {"error": f"Tool call {name!r} was rejected by the approver"}, max_chars
    )


def _error_tool_message(exc: Exception, max_chars: Optional[int]) -> str:
    return _tool_result_content({"error": f"{type(exc).__name__}: {exc}"}, max_chars)


def _copy_history_content(value: Any, *, where: str, allow_none: bool = False) -> Any:
    if value is None:
        if allow_none:
            return None
        raise CRAWLOSException(
            f"{where} content must be a string or a list of content blocks"
        )
    if isinstance(value, str):
        return value
    if isinstance(value, (list, tuple)):
        return copy.deepcopy(list(value))
    raise CRAWLOSException(
        f"{where} content must be a string or a list of content blocks, "
        f"got {type(value).__name__}"
    )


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
    parsed = _parse_arguments(arguments, name)
    return {
        "id": call_id,
        "type": "function",
        "function": {
            "name": name,
            "arguments": json.dumps(parsed, default=str, ensure_ascii=False),
        },
    }


def _normalize_history(
    history: Any, system_prompt: Optional[str]
) -> List[Dict[str, Any]]:
    """Validate and copy prior conversation messages (OpenAI chat format).

    Accepts the ``messages`` list returned in an :class:`AgentResult` as well
    as hand-written transcripts. Each message is copied and normalized to the
    canonical shape produced by the loop, so the caller's objects are never
    mutated. When ``system_prompt`` is given, a leading system message in
    ``history`` is dropped and replaced by ``system_prompt``.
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
                f"{where} tool message must have a non-empty string " "'tool_call_id'"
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


def _initial_messages(
    prompt: str,
    system_prompt: Optional[str],
    history: Sequence[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    messages: List[Dict[str, Any]] = []
    if system_prompt:
        messages.append({"role": "system", "content": system_prompt})
    messages.extend(history)
    messages.append({"role": "user", "content": prompt})
    return messages


def _prepare(
    cls: Any,
    prompt: Any,
    system_prompt: Any,
    history: Any,
    tools: Optional[Iterable[str]],
    tool_style: str,
    max_steps: Any,
    parallel_tool_calls: Any,
    approve_tools: Optional[Iterable[str]],
    approval_timeout_seconds: Any,
    approval_on_timeout: str,
    on_tool_error: str,
    step_name: Any,
    max_tool_result_chars: Any,
) -> Tuple[List[str], List[Dict[str, Any]], Set[str], List[Dict[str, Any]]]:
    _validate_options(
        prompt,
        system_prompt,
        tool_style,
        max_steps,
        parallel_tool_calls,
        approval_timeout_seconds,
        approval_on_timeout,
        on_tool_error,
        step_name,
        max_tool_result_chars,
    )
    history_messages = _normalize_history(history, system_prompt)
    selected, schemas = _select_tools(cls, tools, tool_style)
    approve = _normalize_approve_tools(approve_tools, selected)
    if getattr(cls, "workflow_id", None) is None:
        raise CRAWLOSException(
            "CRAWLOS.run_agent() must be called from within a workflow; "
            "decorate the calling function with @CRAWLOS.workflow()"
        )
    messages = _initial_messages(prompt, system_prompt, history_messages)
    return selected, schemas, approve, messages


def _finish(
    output: Any,
    messages: List[Dict[str, Any]],
    steps: int,
    tool_calls: int,
    return_transcript: bool,
) -> Any:
    messages.append({"role": "assistant", "content": output})
    if return_transcript:
        return AgentResult(
            output=output, messages=messages, steps=steps, tool_calls=tool_calls
        )
    return output


# ---------------------------------------------------------------------------
# Sync loop
# ---------------------------------------------------------------------------


def _execute_tool_sync(
    cls: Any,
    call: AgentToolCall,
    call_id: str,
    *,
    step: int,
    index: int,
    step_name: str,
    selected: Sequence[str],
    exposed: Set[str],
    approve: Set[str],
    approval_timeout_seconds: float,
    approval_on_timeout: str,
    on_tool_error: str,
    max_tool_result_chars: Optional[int],
) -> Tuple[str, bool]:
    if call.name not in exposed:
        if on_tool_error == "raise":
            known = ", ".join(selected) or "(none)"
            raise CRAWLOSException(
                f"Unknown tool {call.name!r}. Available tools: {known}"
            )
        return _unknown_tool_message(call.name, selected, max_tool_result_chars), False
    if call.name in approve:
        approved = cls.await_approval(
            _approval_topic(step_name, step, index, call.name),
            timeout_seconds=approval_timeout_seconds,
            on_timeout=approval_on_timeout,
            prompt=_approval_prompt(call),
            details={
                "tool": call.name,
                "arguments": call.arguments,
                "step": step,
                "call_id": call_id,
            },
        )
        if not approved:
            return _rejected_tool_message(call.name, max_tool_result_chars), False
    try:
        result = cls.call_tool(call.name, call.arguments)
    except CRAWLOSBudgetExceededError:
        raise
    except Exception as exc:
        if on_tool_error == "raise":
            raise
        return _error_tool_message(exc, max_tool_result_chars), True
    return _tool_result_content(result, max_tool_result_chars), True


def run_agent(
    cls: Any,
    model: Callable[..., Any],
    prompt: str,
    *,
    system_prompt: Optional[str] = None,
    history: Optional[Iterable[Mapping[str, Any]]] = None,
    tools: Optional[Iterable[str]] = None,
    tool_style: str = "openai",
    max_steps: int = DEFAULT_MAX_STEPS,
    parallel_tool_calls: bool = False,
    approve_tools: Optional[Iterable[str]] = None,
    approval_timeout_seconds: float = 60.0,
    approval_on_timeout: str = "deny",
    on_tool_error: str = "return",
    provider: str = "auto",
    input_cost_per_1m: Optional[float] = None,
    output_cost_per_1m: Optional[float] = None,
    record_usage: bool = True,
    step_name: str = DEFAULT_STEP_NAME,
    return_transcript: bool = False,
    max_tool_result_chars: Optional[int] = None,
) -> Any:
    """Run a durable, model-agnostic tool-calling agent loop (sync).

    Must be called from within a workflow body. ``model(messages, tools)`` is
    invoked once per turn as a checkpointed LLM step (so a replay returns the
    recorded response without calling the model again, and token usage is
    charged to the active budget). Each requested tool call runs through
    ``CRAWLOS.call_tool`` as its own checkpointed step.

    ``history`` continues an earlier conversation: pass the ``messages`` of a
    previous :class:`AgentResult` (or a hand-written OpenAI-format
    transcript); the new ``prompt`` is appended as the next user message.

    ``parallel_tool_calls`` is accepted for API symmetry but sync workflows
    always execute tool calls sequentially: durable steps in a sync workflow
    share one execution context, so use :func:`run_agent_async` inside an
    async workflow for concurrent tool execution.

    See :meth:`CRAWLOS.run_agent` for the full parameter documentation.
    """
    selected, schemas, approve, messages = _prepare(
        cls,
        prompt,
        system_prompt,
        history,
        tools,
        tool_style,
        max_steps,
        parallel_tool_calls,
        approve_tools,
        approval_timeout_seconds,
        approval_on_timeout,
        on_tool_error,
        step_name,
        max_tool_result_chars,
    )
    exposed = set(selected)
    used_ids = _history_call_ids(messages)
    tool_calls_used = 0
    for step in range(max_steps):
        response = cls.call_llm(
            model,
            messages,
            schemas,
            provider=provider,
            input_cost_per_1m=input_cost_per_1m,
            output_cost_per_1m=output_cost_per_1m,
            record_usage=record_usage,
            name=f"{step_name}.llm.{step}",
        )
        turn = parse_agent_turn(response)
        if not turn.tool_calls:
            output = turn.content if turn.content is not None else ""
            return _finish(
                output, messages, step + 1, tool_calls_used, return_transcript
            )
        if step + 1 >= max_steps:
            raise CRAWLOSException(
                f"Agent did not finish within max_steps={max_steps}: the model "
                f"requested {len(turn.tool_calls)} more tool call(s) on the last "
                "allowed step"
            )
        call_ids = _call_ids(step_name, step, turn, used_ids)
        messages.append(_assistant_tool_message(turn, call_ids))
        for index, (call_id, call) in enumerate(zip(call_ids, turn.tool_calls)):
            content, executed = _execute_tool_sync(
                cls,
                call,
                call_id,
                step=step,
                index=index,
                step_name=step_name,
                selected=selected,
                exposed=exposed,
                approve=approve,
                approval_timeout_seconds=approval_timeout_seconds,
                approval_on_timeout=approval_on_timeout,
                on_tool_error=on_tool_error,
                max_tool_result_chars=max_tool_result_chars,
            )
            if executed:
                tool_calls_used += 1
            messages.append(
                {
                    "role": "tool",
                    "tool_call_id": call_id,
                    "name": call.name,
                    "content": content,
                }
            )
    raise CRAWLOSException(
        f"Agent did not finish within max_steps={max_steps}"
    )  # pragma: no cover - loop always returns or raises above


# ---------------------------------------------------------------------------
# Async loop
# ---------------------------------------------------------------------------


async def _authorize_tool_async(
    cls: Any,
    call: AgentToolCall,
    call_id: str,
    *,
    step: int,
    index: int,
    step_name: str,
    selected: Sequence[str],
    exposed: Set[str],
    approve: Set[str],
    approval_timeout_seconds: float,
    approval_on_timeout: str,
    on_tool_error: str,
    max_tool_result_chars: Optional[int],
) -> Tuple[Optional[str], bool]:
    """Check exposure and approval for one call.

    Returns ``(content, should_run)``. When ``should_run`` is false, ``content``
    is the message to feed back to the model (unknown tool or rejected call).
    """
    if call.name not in exposed:
        if on_tool_error == "raise":
            known = ", ".join(selected) or "(none)"
            raise CRAWLOSException(
                f"Unknown tool {call.name!r}. Available tools: {known}"
            )
        return _unknown_tool_message(call.name, selected, max_tool_result_chars), False
    if call.name in approve:
        approved = await cls.await_approval_async(
            _approval_topic(step_name, step, index, call.name),
            timeout_seconds=approval_timeout_seconds,
            on_timeout=approval_on_timeout,
            prompt=_approval_prompt(call),
            details={
                "tool": call.name,
                "arguments": call.arguments,
                "step": step,
                "call_id": call_id,
            },
        )
        if not approved:
            return _rejected_tool_message(call.name, max_tool_result_chars), False
    return None, True


async def _run_tool_async(
    cls: Any,
    call: AgentToolCall,
    *,
    on_tool_error: str,
    max_tool_result_chars: Optional[int],
) -> Tuple[str, bool]:
    """Execute one authorized tool call and render its result for the model."""
    try:
        result = await cls.call_tool_async(call.name, call.arguments)
    except CRAWLOSBudgetExceededError:
        raise
    except Exception as exc:
        if on_tool_error == "raise":
            raise
        return _error_tool_message(exc, max_tool_result_chars), True
    return _tool_result_content(result, max_tool_result_chars), True


async def _execute_tool_async(
    cls: Any,
    call: AgentToolCall,
    call_id: str,
    *,
    step: int,
    index: int,
    step_name: str,
    selected: Sequence[str],
    exposed: Set[str],
    approve: Set[str],
    approval_timeout_seconds: float,
    approval_on_timeout: str,
    on_tool_error: str,
    max_tool_result_chars: Optional[int],
) -> Tuple[str, bool]:
    content, should_run = await _authorize_tool_async(
        cls,
        call,
        call_id,
        step=step,
        index=index,
        step_name=step_name,
        selected=selected,
        exposed=exposed,
        approve=approve,
        approval_timeout_seconds=approval_timeout_seconds,
        approval_on_timeout=approval_on_timeout,
        on_tool_error=on_tool_error,
        max_tool_result_chars=max_tool_result_chars,
    )
    if not should_run:
        assert content is not None
        return content, False
    return await _run_tool_async(
        cls,
        call,
        on_tool_error=on_tool_error,
        max_tool_result_chars=max_tool_result_chars,
    )


async def _execute_turn_tools_async(
    cls: Any,
    turn: AgentTurn,
    call_ids: Sequence[str],
    *,
    step: int,
    step_name: str,
    selected: Sequence[str],
    exposed: Set[str],
    approve: Set[str],
    approval_timeout_seconds: float,
    approval_on_timeout: str,
    on_tool_error: str,
    max_tool_result_chars: Optional[int],
    parallel_tool_calls: bool,
) -> List[Tuple[str, bool]]:
    """Execute every tool call of one model turn, in order.

    Approvals and unknown-tool checks always run sequentially in call order so
    their durable steps stay deterministic. When ``parallel_tool_calls`` is
    enabled, the authorized tool bodies run concurrently with
    ``asyncio.gather`` and their results are returned in call order.
    """
    results: List[Optional[Tuple[str, bool]]] = [None] * len(turn.tool_calls)
    if parallel_tool_calls and len(turn.tool_calls) > 1:
        pending: List[Tuple[int, AgentToolCall]] = []
        for index, (call_id, call) in enumerate(zip(call_ids, turn.tool_calls)):
            content, should_run = await _authorize_tool_async(
                cls,
                call,
                call_id,
                step=step,
                index=index,
                step_name=step_name,
                selected=selected,
                exposed=exposed,
                approve=approve,
                approval_timeout_seconds=approval_timeout_seconds,
                approval_on_timeout=approval_on_timeout,
                on_tool_error=on_tool_error,
                max_tool_result_chars=max_tool_result_chars,
            )
            if should_run:
                pending.append((index, call))
            else:
                assert content is not None
                results[index] = (content, False)
        if pending:
            outcomes = await asyncio.gather(
                *(
                    _run_tool_async(
                        cls,
                        call,
                        on_tool_error=on_tool_error,
                        max_tool_result_chars=max_tool_result_chars,
                    )
                    for _, call in pending
                ),
                return_exceptions=True,
            )
            for (index, _), outcome in zip(pending, outcomes):
                if isinstance(outcome, BaseException):
                    raise outcome
                results[index] = outcome
    else:
        for index, (call_id, call) in enumerate(zip(call_ids, turn.tool_calls)):
            results[index] = await _execute_tool_async(
                cls,
                call,
                call_id,
                step=step,
                index=index,
                step_name=step_name,
                selected=selected,
                exposed=exposed,
                approve=approve,
                approval_timeout_seconds=approval_timeout_seconds,
                approval_on_timeout=approval_on_timeout,
                on_tool_error=on_tool_error,
                max_tool_result_chars=max_tool_result_chars,
            )
    finalized: List[Tuple[str, bool]] = []
    for result in results:
        assert result is not None
        finalized.append(result)
    return finalized


async def run_agent_async(
    cls: Any,
    model: Callable[..., Any],
    prompt: str,
    *,
    system_prompt: Optional[str] = None,
    history: Optional[Iterable[Mapping[str, Any]]] = None,
    tools: Optional[Iterable[str]] = None,
    tool_style: str = "openai",
    max_steps: int = DEFAULT_MAX_STEPS,
    parallel_tool_calls: bool = False,
    approve_tools: Optional[Iterable[str]] = None,
    approval_timeout_seconds: float = 60.0,
    approval_on_timeout: str = "deny",
    on_tool_error: str = "return",
    provider: str = "auto",
    input_cost_per_1m: Optional[float] = None,
    output_cost_per_1m: Optional[float] = None,
    record_usage: bool = True,
    step_name: str = DEFAULT_STEP_NAME,
    return_transcript: bool = False,
    max_tool_result_chars: Optional[int] = None,
) -> Any:
    """Async variant of :func:`run_agent`, for async workflow bodies.

    ``model`` may be a sync or async callable; async tools are awaited and
    approvals use ``await_approval_async``. With ``parallel_tool_calls=True``
    and more than one tool call in a model turn, the tool calls run
    concurrently and their results are fed back to the model in the original
    call order. Approvals are still requested sequentially in call order.
    ``history`` behaves exactly as in :func:`run_agent`.
    """
    selected, schemas, approve, messages = _prepare(
        cls,
        prompt,
        system_prompt,
        history,
        tools,
        tool_style,
        max_steps,
        parallel_tool_calls,
        approve_tools,
        approval_timeout_seconds,
        approval_on_timeout,
        on_tool_error,
        step_name,
        max_tool_result_chars,
    )
    exposed = set(selected)
    used_ids = _history_call_ids(messages)
    tool_calls_used = 0
    for step in range(max_steps):
        response = await cls.call_llm_async(
            model,
            messages,
            schemas,
            provider=provider,
            input_cost_per_1m=input_cost_per_1m,
            output_cost_per_1m=output_cost_per_1m,
            record_usage=record_usage,
            name=f"{step_name}.llm.{step}",
        )
        turn = parse_agent_turn(response)
        if not turn.tool_calls:
            output = turn.content if turn.content is not None else ""
            return _finish(
                output, messages, step + 1, tool_calls_used, return_transcript
            )
        if step + 1 >= max_steps:
            raise CRAWLOSException(
                f"Agent did not finish within max_steps={max_steps}: the model "
                f"requested {len(turn.tool_calls)} more tool call(s) on the last "
                "allowed step"
            )
        call_ids = _call_ids(step_name, step, turn, used_ids)
        messages.append(_assistant_tool_message(turn, call_ids))
        turn_results = await _execute_turn_tools_async(
            cls,
            turn,
            call_ids,
            step=step,
            step_name=step_name,
            selected=selected,
            exposed=exposed,
            approve=approve,
            approval_timeout_seconds=approval_timeout_seconds,
            approval_on_timeout=approval_on_timeout,
            on_tool_error=on_tool_error,
            max_tool_result_chars=max_tool_result_chars,
            parallel_tool_calls=parallel_tool_calls,
        )
        for (call_id, call), (content, executed) in zip(
            zip(call_ids, turn.tool_calls), turn_results
        ):
            if executed:
                tool_calls_used += 1
            messages.append(
                {
                    "role": "tool",
                    "tool_call_id": call_id,
                    "name": call.name,
                    "content": content,
                }
            )
    raise CRAWLOSException(
        f"Agent did not finish within max_steps={max_steps}"
    )  # pragma: no cover - loop always returns or raises above
