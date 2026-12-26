"""Tests for the MCP integration (skipped when the mcp package is absent)."""

import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any, AsyncIterator, List, Optional

import pytest

pytest.importorskip("mcp")

import importlib  # noqa: E402

try:
    # MCP 1.x
    _server_cls = vars(importlib.import_module("mcp.server.fastmcp"))["FastMCP"]
except ImportError:
    # MCP 2.x renamed FastMCP to MCPServer.
    _server_cls = vars(importlib.import_module("mcp.server.mcpserver"))["MCPServer"]

from crawlos import CRAWLOS, CRAWLOSBudgetExceededError  # noqa: E402
from crawlos._error import CRAWLOSException  # noqa: E402
from crawlos.integrations import mcp as mcp_integration  # noqa: E402
from crawlos.integrations.mcp import mcp_session, mcp_tools  # noqa: E402
from tests.conftest import reexecute_workflow_by_id  # noqa: E402


@asynccontextmanager
async def _connected_session(server: Any) -> AsyncIterator[Any]:
    """Connect an MCP ClientSession to an in-memory server (1.x and 2.x)."""
    if hasattr(server, "_mcp_server"):
        helpers = vars(importlib.import_module("mcp.shared.memory"))

        async with helpers["create_connected_server_and_client_session"](
            server._mcp_server
        ) as session:
            yield session
        return
    from mcp import ClientSession
    from mcp.client._memory import InMemoryTransport

    async with InMemoryTransport(server) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            yield session


def _make_server(name: str) -> Any:
    server = _server_cls(name)

    def add_numbers(a: int, b: int) -> int:
        """Add two numbers"""
        return a + b

    _ = server.tool()(add_numbers)

    def echo_text(text: str) -> str:
        """Echo text"""
        return f"echo:{text}"

    _ = server.tool()(echo_text)

    def explode(reason: str) -> str:
        """Always fails"""
        raise ValueError(f"kaboom: {reason}")

    _ = server.tool()(explode)

    return server


@pytest.mark.asyncio
async def test_mcp_tools_registers_tools_with_schemas(crawlos: CRAWLOS) -> None:
    server = _make_server("register-test")
    async with _connected_session(server) as session:
        await session.initialize()
        infos = await mcp_tools(session, prefix="mcp_reg_")
        names = [info.name for info in infos]
        assert names == [
            "mcp_reg_add_numbers",
            "mcp_reg_echo_text",
            "mcp_reg_explode",
        ]
        add_info = infos[0]
        assert add_info.description == "Add two numbers"
        assert add_info.parameters["type"] == "object"
        assert add_info.parameters["properties"]["a"]["type"] == "integer"
        assert set(add_info.parameters["required"]) == {"a", "b"}
        assert callable(add_info.func)

        openai_schemas = {s["function"]["name"] for s in CRAWLOS.tool_schemas()}
        assert set(names) <= openai_schemas
        anthropic_schemas = {s["name"] for s in CRAWLOS.tool_schemas("anthropic")}
        assert set(names) <= anthropic_schemas

        subset = await mcp_tools(session, names=["echo_text"], prefix="mcp_sub_")
        assert [info.name for info in subset] == ["mcp_sub_echo_text"]
        assert subset[0].parameters["properties"]["text"]["type"] == "string"

        with pytest.raises(CRAWLOSException, match="Unknown MCP tool"):
            await mcp_tools(session, names=["does_not_exist"])
        with pytest.raises(CRAWLOSException, match="prefix must be a string"):
            await mcp_tools(session, prefix=123)  # type: ignore[arg-type]
        with pytest.raises(CRAWLOSException, match="iterable of tool name"):
            await mcp_tools(session, names="echo_text")


@pytest.mark.asyncio
async def test_mcp_tools_paginates_and_handles_missing_description(
    crawlos: CRAWLOS,
) -> None:
    cursors: List[Any] = []

    class FakeSession:
        async def list_tools(self, cursor: Any = None, *, params: Any = None) -> Any:
            if params is not None:
                cursor = getattr(params, "cursor", None)
            cursors.append(cursor)
            if cursor is None:
                return SimpleNamespace(
                    tools=[
                        SimpleNamespace(
                            name="first",
                            description=None,
                            inputSchema={"type": "object", "properties": {}},
                        )
                    ],
                    nextCursor="page-2",
                )
            return SimpleNamespace(
                tools=[
                    SimpleNamespace(
                        name="second",
                        description="Second tool",
                        inputSchema={"type": "object", "properties": {}},
                    )
                ],
                nextCursor=None,
            )

    infos = await mcp_tools(FakeSession(), prefix="mcp_page_")
    assert cursors == [None, "page-2"]
    assert [info.name for info in infos] == ["mcp_page_first", "mcp_page_second"]
    assert infos[0].description == ""
    assert infos[1].description == "Second tool"


@pytest.mark.asyncio
async def test_mcp_tool_calls_are_durable_and_budgeted(
    crawlos: CRAWLOS,
) -> None:
    calls: List[int] = []
    server = _server_cls("durable-mcp")

    def double(value: int) -> int:
        """Double a number"""
        calls.append(value)
        return value * 2

    _ = server.tool()(double)

    def explode(reason: str) -> str:
        """Always fails"""
        raise ValueError(f"kaboom: {reason}")

    _ = server.tool()(explode)

    @CRAWLOS.workflow(budget={"max_tool_calls": 2})
    async def run() -> Any:
        async with _connected_session(server) as session:
            await session.initialize()
            await mcp_tools(session, prefix="mcp_dur_")
            ok = await CRAWLOS.call_tool_async("mcp_dur_double", {"value": 21})
            failed = await CRAWLOS.call_tool_async("mcp_dur_explode", {"reason": "bad"})
            return ok, failed, await CRAWLOS.get_budget_async()

    handle = await CRAWLOS.start_workflow_async(run)
    ok, failed, budget = await handle.get_result()
    assert ok["isError"] is False
    assert ok["content"] == [{"type": "text", "text": "42"}]
    assert ok["structuredContent"] == {"result": 42}
    assert failed["isError"] is True
    # MCP 1.x includes the exception text; 2.x only names the failed tool.
    assert "explode" in failed["content"][0]["text"]
    assert calls == [21]
    assert budget["usage"]["tool_calls"] == 2

    replayed = await asyncio.to_thread(
        lambda: reexecute_workflow_by_id(crawlos, handle.workflow_id).get_result()
    )
    assert replayed[0]["content"] == ok["content"]
    assert replayed[0]["structuredContent"] == {"result": 42}
    assert replayed[1]["isError"] is True
    assert replayed[2]["usage"]["tool_calls"] == 2
    assert calls == [21]


@pytest.mark.asyncio
async def test_mcp_tool_calls_are_budgeted(crawlos: CRAWLOS) -> None:
    calls: List[int] = []
    server = _server_cls("budget-mcp")

    def bump(value: int) -> int:
        """Bump a value"""
        calls.append(value)
        return value + 1

    _ = server.tool()(bump)

    @CRAWLOS.workflow(budget={"max_tool_calls": 1})
    async def run() -> Any:
        async with _connected_session(server) as session:
            await session.initialize()
            await mcp_tools(session, prefix="mcp_budget_")
            first = await CRAWLOS.call_tool_async("mcp_budget_bump", {"value": 1})
            second = await CRAWLOS.call_tool_async("mcp_budget_bump", {"value": 2})
            return first, second

    handle = await CRAWLOS.start_workflow_async(run)
    caught: Optional[BaseException] = None
    try:
        await handle.get_result()
    except BaseException as exc:
        caught = exc
    assert caught is not None
    # The in-memory MCP helper runs inside an anyio task group, which wraps the
    # workflow failure in a single-exception ExceptionGroup.
    while type(caught).__name__ in ("ExceptionGroup", "BaseExceptionGroup"):
        exceptions: Any = getattr(caught, "exceptions", ())
        if len(exceptions) != 1:
            break
        caught = exceptions[0]
    assert isinstance(caught, CRAWLOSBudgetExceededError)
    assert caught.limit_name == "max_tool_calls"
    assert calls == [1]


@pytest.mark.asyncio
async def test_mcp_session_validates_config() -> None:
    bad_configs: List[Any] = [
        "not-a-mapping",
        {},
        {"command": ""},
        {"command": 123},
        {"command": "server", "args": "not-a-list"},
        {"command": "server", "args": [1]},
        {"command": "server", "env": {"A": 1}},
        {"command": "server", "cwd": 123},
        {"url": ""},
        {"url": "http://example.test/mcp", "transport": "websocket"},
        {"url": "http://example.test/mcp", "headers": {"Authorization": 1}},
    ]
    for config in bad_configs:
        with pytest.raises(CRAWLOSException):
            async with mcp_session(config):
                pass

    with pytest.raises(CRAWLOSException, match="read_timeout_seconds"):
        async with mcp_session({"command": "server"}, read_timeout_seconds=-1):
            pass


@pytest.mark.asyncio
async def test_mcp_missing_dependency_has_clear_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(mcp_integration, "_mcp", None)
    with pytest.raises(CRAWLOSException, match=r"crawlos\[mcp\]"):
        async with mcp_session({"command": "server"}):
            pass
    with pytest.raises(CRAWLOSException, match=r"crawlos\[mcp\]"):
        await mcp_tools(object())
