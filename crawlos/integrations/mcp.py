"""MCP (Model Context Protocol) integration: MCP server tools as durable tools.

Usage::

    from crawlos import CRAWLOS
    from crawlos.integrations.mcp import mcp_session, mcp_tools

    @CRAWLOS.workflow(budget={"max_tool_calls": 8})
    async def agent() -> str:
        async with mcp_session({"command": "python", "args": ["server.py"]}) as session:
            await mcp_tools(session, prefix="fs_")
            result = await CRAWLOS.call_tool("fs_read_file", {"path": "README.md"})
            return result["content"][0]["text"]

Every tool listed by the server is registered as a durable CRAWLOS tool: calls
run inside a checkpointed step (a replayed workflow reuses the recorded result
without calling the server again), count against the run's ``max_tool_calls``
budget, and expose their JSON schema through ``CRAWLOS.tool_schemas()`` so any
LLM function-calling API (or the other CrawlOS framework adapters) can use
them. Results are normalized to plain picklable dicts with ``isError``,
``content`` and, when the server provides it, ``structuredContent``.

The ``mcp`` package is optional (``pip install 'crawlos[mcp]'``). Importing
this module works without it; the functions raise a clear ``CRAWLOSException``
when the package is missing.
"""

from __future__ import annotations

from contextlib import AsyncExitStack, asynccontextmanager
from datetime import timedelta
from typing import Any, AsyncIterator, Dict, Iterable, List, Mapping, Optional

from .._agent import ToolInfo, make_tool_decorator
from .._error import CRAWLOSException

try:
    import mcp as _mcp
except ImportError:  # pragma: no cover - exercised only without the extra
    _mcp = None  # type: ignore[assignment]


def _require_mcp() -> None:
    if _mcp is None:
        raise CRAWLOSException(
            "The MCP integration requires the 'mcp' package. "
            "Install it with: pip install 'crawlos[mcp]'"
        )


def _string_mapping(label: str, value: Any) -> Dict[str, str]:
    if not isinstance(value, Mapping) or not all(
        isinstance(key, str) and isinstance(item, str) for key, item in value.items()
    ):
        raise CRAWLOSException(f"{label} must be a mapping of strings")
    return dict(value)


def _validate_server_config(server_config: Any) -> Dict[str, Any]:
    if not isinstance(server_config, Mapping):
        raise CRAWLOSException(
            "server_config must be a mapping with either 'command' (stdio "
            "transport) or 'url' (streamable-http/sse transport)"
        )
    config = dict(server_config)
    if config.get("command") is not None:
        command = config["command"]
        if not isinstance(command, str) or not command:
            raise CRAWLOSException(
                "server_config['command'] must be a non-empty string"
            )
        args = config.get("args")
        if args is None:
            args = []
        if (
            isinstance(args, str)
            or not isinstance(args, (list, tuple))
            or not all(isinstance(arg, str) for arg in args)
        ):
            raise CRAWLOSException("server_config['args'] must be a list of strings")
        env = config.get("env")
        cwd = config.get("cwd")
        if cwd is not None and not isinstance(cwd, str):
            raise CRAWLOSException("server_config['cwd'] must be a string")
        return {
            "transport": "stdio",
            "command": command,
            "args": list(args),
            "env": (
                _string_mapping("server_config['env']", env)
                if env is not None
                else None
            ),
            "cwd": cwd,
        }
    url = config.get("url")
    if url is None:
        raise CRAWLOSException(
            "server_config must define either 'command' (stdio transport) or "
            "'url' (streamable-http/sse transport)"
        )
    if not isinstance(url, str) or not url:
        raise CRAWLOSException("server_config['url'] must be a non-empty string")
    transport = config.get("transport") or "streamable-http"
    if transport in ("http", "streamable_http", "streamablehttp"):
        transport = "streamable-http"
    if transport not in ("streamable-http", "sse"):
        raise CRAWLOSException(
            "server_config['transport'] must be 'streamable-http' or 'sse', "
            f"got {transport!r}"
        )
    headers = config.get("headers")
    return {
        "transport": transport,
        "url": url,
        "headers": (
            _string_mapping("server_config['headers']", headers)
            if headers is not None
            else None
        ),
    }


def _mcp_major_version() -> int:
    """Return the installed MCP SDK major version (1.x vs 2.x APIs differ)."""
    try:
        from importlib.metadata import version

        return int(version("mcp").split(".", 1)[0])
    except Exception:  # pragma: no cover - very old or vendored installs
        return 1


async def _open_transport(stack: AsyncExitStack, config: Dict[str, Any]) -> Any:
    if config["transport"] == "stdio":
        from mcp.client.stdio import StdioServerParameters, stdio_client

        params = StdioServerParameters(
            command=config["command"],
            args=config["args"],
            env=config["env"],
            cwd=config["cwd"],
        )
        return await stack.enter_async_context(stdio_client(params))

    kwargs: Dict[str, Any] = {}
    if config["headers"] is not None:
        kwargs["headers"] = config["headers"]
    if config["transport"] == "streamable-http":
        import mcp.client.streamable_http as streamable_http

        # Resolve version-dependent attributes dynamically: MCP 1.x and 2.x
        # expose different client factories and this keeps strict type checking
        # happy without depending on a single SDK version's stubs.
        streamable_http_client = getattr(
            streamable_http, "streamable_http_client", None
        )
        if streamable_http_client is not None:
            # MCP 2.x: headers are configured on an explicit HTTP client.
            kwargs.pop("headers", None)
            if config["headers"] is not None:
                create_mcp_http_client = getattr(
                    streamable_http, "create_mcp_http_client", None
                )
                if create_mcp_http_client is None:
                    raise CRAWLOSException(
                        "Installed MCP SDK does not support custom headers for streamable-http"
                    )
                http_client = create_mcp_http_client(headers=config["headers"])
                await stack.enter_async_context(http_client)
                kwargs["http_client"] = http_client
            return await stack.enter_async_context(
                streamable_http_client(config["url"], **kwargs)
            )
        streamablehttp_client = getattr(streamable_http, "streamablehttp_client")
        return await stack.enter_async_context(
            streamablehttp_client(config["url"], **kwargs)
        )
    from mcp.client.sse import sse_client

    return await stack.enter_async_context(sse_client(config["url"], **kwargs))


def _unwrap_single_exception(exc: BaseException) -> Optional[BaseException]:
    """Unwrap a single-exception ExceptionGroup (for example from an anyio task group)."""
    if type(exc).__name__ not in ("ExceptionGroup", "BaseExceptionGroup"):
        return None
    exceptions = getattr(exc, "exceptions", None)
    if not isinstance(exceptions, (tuple, list)) or len(exceptions) != 1:
        return None
    only = exceptions[0]
    if not isinstance(only, BaseException):
        return None
    nested = _unwrap_single_exception(only)
    return nested if nested is not None else only


@asynccontextmanager
async def mcp_session(
    server_config: Mapping[str, Any],
    *,
    read_timeout_seconds: Optional[float] = None,
) -> AsyncIterator[Any]:
    """Open and initialize an MCP ``ClientSession``.

    Args:
        server_config: How to reach the MCP server. For a stdio server pass
            ``{"command": ..., "args": [...], "env": {...}, "cwd": ...}``
            (only ``command`` is required). For a remote server pass
            ``{"url": ..., "transport": "streamable-http" | "sse",
            "headers": {...}}``; ``transport`` defaults to ``"streamable-http"``.
        read_timeout_seconds: Optional timeout applied to requests on the
            session.

    Errors raised inside the block are re-raised unchanged even when the
    transport's task group wraps them in a single-exception ``ExceptionGroup``.
    """
    _require_mcp()
    config = _validate_server_config(server_config)
    timeout: Any = None
    if read_timeout_seconds is not None:
        if (
            isinstance(read_timeout_seconds, bool)
            or not isinstance(read_timeout_seconds, (int, float))
            or read_timeout_seconds <= 0
        ):
            raise CRAWLOSException(
                "read_timeout_seconds must be a positive number, got "
                f"{read_timeout_seconds!r}"
            )
        # MCP 1.x expects a timedelta; MCP 2.x expects seconds as a float.
        timeout = (
            float(read_timeout_seconds)
            if _mcp_major_version() >= 2
            else timedelta(seconds=float(read_timeout_seconds))
        )

    from mcp import ClientSession

    try:
        async with AsyncExitStack() as stack:
            streams = await _open_transport(stack, config)
            session: Any = await stack.enter_async_context(
                ClientSession(streams[0], streams[1], read_timeout_seconds=timeout)
            )
            await session.initialize()
            yield session
    except BaseException as exc:
        unwrapped = _unwrap_single_exception(exc)
        if unwrapped is not None:
            raise unwrapped from None
        raise


async def _list_tools_page(session: Any, cursor: Optional[str]) -> Any:
    if cursor is None:
        return await session.list_tools()
    try:
        from mcp.types import PaginatedRequestParams
    except ImportError:  # pragma: no cover - older MCP 1.x
        return await session.list_tools(cursor=cursor)
    return await session.list_tools(params=PaginatedRequestParams(cursor=cursor))


async def _list_mcp_tools(session: Any) -> List[Any]:
    tools: List[Any] = []
    cursor: Optional[str] = None
    seen_cursors: set[str] = set()
    while True:
        result = await _list_tools_page(session, cursor)
        tools.extend(result.tools)
        # MCP 1.x exposes the camelCase field; 2.x uses snake_case.
        next_cursor = getattr(result, "nextCursor", None) or getattr(
            result, "next_cursor", None
        )
        if not next_cursor:
            break
        if next_cursor in seen_cursors:
            raise CRAWLOSException(
                "MCP server returned a repeated pagination cursor: " f"{next_cursor!r}"
            )
        seen_cursors.add(next_cursor)
        cursor = next_cursor
    return tools


def normalize_call_tool_result(result: Any) -> Dict[str, Any]:
    """Convert an MCP ``CallToolResult`` into a plain picklable dict."""
    if hasattr(result, "model_dump"):
        dumped = result.model_dump(by_alias=True, exclude_none=True, mode="json")
    elif isinstance(result, Mapping):
        dumped = dict(result)
    else:
        dumped = {
            "content": getattr(result, "content", None),
            "structuredContent": getattr(result, "structuredContent", None),
            "isError": getattr(result, "isError", False),
        }
    normalized: Dict[str, Any] = {
        "isError": bool(dumped.get("isError", False)),
        "content": list(dumped.get("content") or []),
    }
    structured = dumped.get("structuredContent")
    if structured is not None:
        normalized["structuredContent"] = structured
    return normalized


def _make_mcp_invoke(session: Any, original_name: str) -> Any:
    async def invoke(**arguments: Any) -> Dict[str, Any]:
        result = await session.call_tool(original_name, arguments)
        return normalize_call_tool_result(result)

    return invoke


async def mcp_tools(
    session: Any,
    *,
    names: Optional[Iterable[str]] = None,
    prefix: str = "",
    registry: Any = None,
) -> List[ToolInfo]:
    """Register the MCP server's tools as durable CRAWLOS tools.

    Args:
        session: An initialized MCP ``ClientSession`` (see :func:`mcp_session`)
            that remains open while registered tools may be called.
        names: Optional subset of the server's tool names (without ``prefix``).
            Unknown names raise ``CRAWLOSException``.
        prefix: String prepended to each tool name to avoid collisions between
            servers.
        registry: Optional CRAWLOS registry; defaults to the global one.

    Returns:
        Sorted ``ToolInfo`` metadata for the registered tools.
    """
    _require_mcp()
    if not isinstance(prefix, str):
        raise CRAWLOSException(f"prefix must be a string, got {prefix!r}")
    listed = await _list_mcp_tools(session)
    if names is not None:
        if isinstance(names, str):
            raise CRAWLOSException("names must be an iterable of tool name strings")
        wanted = list(names)
        if not all(isinstance(item, str) for item in wanted):
            raise CRAWLOSException("names must be an iterable of tool name strings")
        wanted_set = set(wanted)
        known = {tool.name for tool in listed}
        missing = wanted_set - known
        if missing:
            raise CRAWLOSException(
                "Unknown MCP tool(s): "
                + ", ".join(sorted(missing))
                + ". Available MCP tools: "
                + (", ".join(sorted(known)) or "(none)")
            )
        listed = [tool for tool in listed if tool.name in wanted_set]

    from .._crawlos import CRAWLOS, _get_or_create_crawlos_registry

    reg = registry if registry is not None else _get_or_create_crawlos_registry()
    infos: List[ToolInfo] = []
    for tool in listed:
        original_name = tool.name
        registered_name = prefix + original_name
        schema = getattr(tool, "inputSchema", None)
        if not isinstance(schema, Mapping):
            # MCP 2.x models expose input_schema (alias inputSchema).
            schema = getattr(tool, "input_schema", None)
        if not isinstance(schema, Mapping):
            schema = {"type": "object", "properties": {}}
        make_tool_decorator(
            reg,
            CRAWLOS,
            name=registered_name,
            description=getattr(tool, "description", None) or "",
            parameters=dict(schema),
        )(_make_mcp_invoke(session, original_name))
        infos.append(reg.tool_info_map[registered_name])
    return sorted(infos, key=lambda info: info.name)
