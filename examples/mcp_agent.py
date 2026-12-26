"""MCP server tools as durable CrawlOS tools.

`mcp_tools()` wraps every tool listed by an MCP server as a durable
`@CRAWLOS.tool`: the call is checkpointed, counts against `max_tool_calls` and
is exported to `CRAWLOS.tool_schemas()` for any LLM. This example runs an
in-memory FastMCP server over MCP's memory transport so it works offline.

In production open a real server with `mcp_session()` inside the workflow:

    from crawlos.integrations.mcp import mcp_session, mcp_tools

    @CRAWLOS.workflow(budget={"max_tool_calls": 5})
    async def agent() -> str:
        async with mcp_session({"command": "python", "args": ["my_mcp_server.py"]}) as session:
            await mcp_tools(session, prefix="fs_")
            result = await CRAWLOS.call_tool("fs_read_file", {"path": "README.md"})
            return result["content"][0]["text"]

Remote servers use {"url": "https://.../mcp"} (streamable HTTP, the default)
or {"url": "...", "transport": "sse", "headers": {"Authorization": "..."}}.
Keep the session open while its tools may be called.

Requirements:
    pip install 'crawlos[mcp]'   # or: pip install mcp

Run it:
    python examples/mcp_agent.py
"""

import asyncio
import os
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from crawlos import CRAWLOS, CRAWLOSClient
from crawlos.integrations.mcp import mcp_tools

APP_NAME = "mcp-agent-demo"
DB_PATH = os.path.abspath("mcp_agent.sqlite")
SYSTEM_DB_URL = os.environ.get("CRAWLOS_SYSTEM_DATABASE_URL") or f"sqlite:///{DB_PATH}"

CRAWLOS(config={"name": APP_NAME, "system_database_url": SYSTEM_DB_URL})


@asynccontextmanager
async def _connected_session(server: Any) -> AsyncIterator[Any]:
    """Connect an MCP ClientSession to an in-memory server (1.x and 2.x)."""
    if hasattr(server, "_mcp_server"):
        import importlib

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


@CRAWLOS.workflow(budget={"max_tool_calls": 4, "max_cost_usd": 0.10})
async def inventory_agent(item_id: str) -> dict[str, Any]:
    import importlib

    try:
        # MCP 1.x
        server_cls = vars(importlib.import_module("mcp.server.fastmcp"))["FastMCP"]
    except ImportError:
        # MCP 2.x renamed FastMCP to MCPServer.
        server_cls = vars(importlib.import_module("mcp.server.mcpserver"))["MCPServer"]

    server = server_cls("inventory")

    def lookup_stock(item_id: str) -> int:
        """Return units in stock for an item."""
        print(f"[mcp] lookup_stock({item_id!r})", flush=True)
        return 7

    _ = server.tool()(lookup_stock)

    def reserve_stock(item_id: str, quantity: int) -> str:
        """Reserve units for an order."""
        print(f"[mcp] reserve_stock({item_id!r}, {quantity})", flush=True)
        return f"reserved-{quantity}-of-{item_id}"

    _ = server.tool()(reserve_stock)

    async with _connected_session(server) as session:
        await session.initialize()
        infos = await mcp_tools(session, prefix="inv_")
        print("[demo] registered MCP tools:", [info.name for info in infos], flush=True)
        stock = await CRAWLOS.call_tool_async("inv_lookup_stock", {"item_id": item_id})
        available = int(stock["structuredContent"]["result"])
        reserved = await CRAWLOS.call_tool_async(
            "inv_reserve_stock",
            {"item_id": item_id, "quantity": min(3, available)},
        )
        return {
            "stock": stock,
            "reservation": reserved,
            "budget": await CRAWLOS.get_budget_async(),
        }


async def _run() -> None:
    handle = await CRAWLOS.start_workflow_async(inventory_agent, "sku-42")
    result = await handle.get_result()
    print(
        "[demo] lookup_stock result:", result["stock"]["structuredContent"], flush=True
    )
    print(
        "[demo] reserve_stock result:",
        result["reservation"]["content"][0]["text"],
        flush=True,
    )
    print("[demo] usage:", result["budget"]["usage"], flush=True)
    client = CRAWLOSClient(system_database_url=SYSTEM_DB_URL)
    print("[demo] budget:", client.get_budget(handle.workflow_id), flush=True)
    client.destroy()


if __name__ == "__main__":
    try:
        import mcp  # noqa: F401
    except ImportError:
        raise SystemExit("Install the MCP extra: pip install 'crawlos[mcp]'")
    CRAWLOS.launch()
    asyncio.run(_run())
    CRAWLOS.destroy()
