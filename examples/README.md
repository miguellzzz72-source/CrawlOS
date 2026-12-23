# Durable agent examples

These examples show CrawlOS as the execution layer under an AI agent: every
tool call is checkpointed, every run has a durable budget, and human approval
is a first-class workflow step. Most use SQLite and a fake "LLM" so they run
with no API keys; the OpenAI Agents SDK example uses a real model.

## Run

```bash
python examples/support_refund_agent.py
python examples/sales_proposal_agent.py
python examples/form_automation_agent.py
python examples/llm_agent_loop.py
python examples/durable_agent.py
python examples/durable_agent_providers.py
python examples/durable_chat_agent.py
python examples/durable_llm_agent.py
python examples/mcp_agent.py
python examples/exactly_once_demo.py
```

`durable_agent.py` uses the built-in `CRAWLOS.run_agent()` loop with a fake
OpenAI-style model: each model turn is checkpointed as a durable LLM step, tool
calls run through `CRAWLOS.call_tool`, token usage is charged to the workflow
budget, and `issue_refund` waits for human approval before running (the example
approves it automatically through `CRAWLOSClient`).

`durable_agent_providers.py` runs the same loop through the built-in provider
adapters (`crawlos.integrations.openai.openai_model_async` and
`crawlos.integrations.anthropic.anthropic_model_async`) with in-memory fake
clients, so it needs no API key; it also shows `parallel_tool_calls=True`
executing two tool calls from one model turn concurrently. For a real provider,
drop the fake client and let the adapter create one from the environment:
`openai_model_async("gpt-4o-mini")` (`pip install 'crawlos[openai]'`, `OPENAI_API_KEY`) or
`anthropic_model_async("claude-3-5-sonnet-latest")` (`pip install 'crawlos[anthropic]'`,
`ANTHROPIC_API_KEY`).

`durable_chat_agent.py` shows multi-turn conversations: each chat turn is its
own durable workflow, and the previous turn's `AgentResult.messages` is passed
back as `history` so the model sees the whole conversation. The fake model
answers from the transcript it receives (first question triggers a durable
`customer_plan` tool call; later turns recall earlier questions), and the
transcript grows across turns while every turn stays checkpointed.

`durable_llm_agent.py` shows `@CRAWLOS.llm()` and `CRAWLOS.call_llm_async()`:
a fake OpenAI-style response, an async Anthropic-style stream and a Google
usage-metadata function are checkpointed and charged to the workflow budget
(no API key needed).

`mcp_agent.py` runs an in-memory FastMCP server, registers its tools through
`crawlos.integrations.mcp.mcp_tools()`, and calls them durably with
`CRAWLOS.call_tool_async()`:

```bash
pip install 'crawlos[mcp]'   # or: pip install mcp
python examples/mcp_agent.py
```

Use `mcp_session({"command": "python", "args": ["my_server.py"]})` for a
stdio server, or `mcp_session({"url": "https://.../mcp"})` (streamable HTTP by
default, or `"transport": "sse"`) for a remote one.

The OpenAI Agents SDK example needs an API key and the optional package:

```bash
pip install openai-agents
export OPENAI_API_KEY=sk-...
python examples/openai_agents_agent.py
```

`openai_agents_agent.py` builds an async CrawlOS workflow whose tools are
exposed to `agents.Agent` through `crawlos_tools()`; each model-requested tool
call still runs through its durable `@CRAWLOS.tool` wrapper and counts against
the run's budget.

The LangGraph example runs a deterministic graph offline (no API key):

```bash
pip install langchain-core langgraph
python examples/langgraph_agent.py
```

`langgraph_agent.py` exposes the same durable tools to LangGraph as LangChain
`StructuredTool`s through `crawlos.integrations.langgraph.crawlos_tools()`;
its docstring also shows how to bind them to a chat model with
`create_react_agent(model, crawlos_tools())`.

The PydanticAI example also runs offline by default (using PydanticAI's
TestModel):

```bash
pip install pydantic-ai
python examples/pydantic_ai_agent.py
```

`pydantic_ai_agent.py` exposes the durable tools to PydanticAI through
`crawlos.integrations.pydantic_ai.crawlos_tools()`. Set
`PYDANTIC_AI_MODEL=openai:gpt-4o-mini` and `OPENAI_API_KEY` to run it with a
real model (`pip install "pydantic-ai[openai]"`).

`exactly_once_demo.py` runs itself twice in child processes: the first run
charges a fake payment provider and then dies before the tool call is
checkpointed; the second recovers the workflow, the tool body runs again with
the same `CRAWLOS.idempotency_key`, and the provider deduplicates it so the
ledger ends with two attempts and one real charge.

`llm_agent_loop.py` is the model-agnostic pattern: the fake LLM returns
`{"name": ..., "arguments": ...}`, the workflow dispatches it through
`CRAWLOS.call_tool(...)`, and `CRAWLOS.tool_schemas("openai")` (or
`"anthropic"`) gives the tool definitions to send to the model.

## Crash recovery demo

The refund agent can kill its own process right after the first tool call.
Run it twice with the same SQLite database:

```bash
CRAWLOS_DEMO_CRASH=1 python examples/support_refund_agent.py
python examples/support_refund_agent.py
```

The first run prints `[tool] looking up order ...` and dies. The second run
recovers the workflow, does **not** call `lookup_order` again, asks for
approval, issues the refund once and prints the result.

## The primitives

```python
@CRAWLOS.tool()
def charge(amount: int) -> str: ...

@CRAWLOS.workflow()
def refund_agent(order_id: str) -> str:
    CRAWLOS.set_budget(max_tool_calls=5, max_cost_usd=0.10)
    order = lookup_order(order_id)
    CRAWLOS.record_usage(tokens=120, cost_usd=0.002)
    if not CRAWLOS.await_approval(f"refund-{order_id}", timeout_seconds=60):
        return "rejected"
    return charge(order["amount"])
```

Approvals can be sent from anywhere with `CRAWLOSClient.approve(workflow_id, topic)`
or `CRAWLOSClient.reject(workflow_id, topic)`.
