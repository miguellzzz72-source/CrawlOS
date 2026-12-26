<div align="center">

# CRAWLOS

**Durable execution for AI agents and Python workflows. No orchestrator, no message broker, no extra infrastructure.**

[![Tests](https://github.com/miguellzzz72-source/CrawlOS/actions/workflows/unit-test.yml/badge.svg)](https://github.com/miguellzzz72-source/CrawlOS/actions/workflows/unit-test.yml)
![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](./LICENSE)

**English** · [Português](./README.pt-BR.md)

[Quickstart](#quickstart) · [Features](#features) · [How it works](#how-it-works) · [CLI](#cli) · [Contributing](./CONTRIBUTING.md)

</div>

---

<p align="center">
  <a href="https://github.com/miguellzzz72-source/CrawlOS/blob/main/docs/media/crawlos-premium.mp4">
    <img src="https://raw.githubusercontent.com/miguellzzz72-source/CrawlOS/main/docs/media/crawlos-premium-poster.png" alt="CRAWLOS demo video — your agent can stop, its progress does not" width="80%">
  </a>
</p>
<p align="center">
  <sub><a href="https://github.com/miguellzzz72-source/CrawlOS/blob/main/docs/media/crawlos-premium.mp4">▶ Watch the 30-second CRAWLOS demo</a> (video in Portuguese, MP4)</sub>
</p>

## What is CRAWLOS?

CRAWLOS is the **durable execution layer for AI agents and Python workflows**. Your agent's tool calls become checkpointed steps: if the process dies mid-run, the agent resumes from the last completed step instead of repeating side effects — no duplicate payments, no duplicate emails, no double-charged tokens.

Agents are not the only user: any Python function can be made restartable with the same primitives. The infrastructure requirement is a database: **Postgres** in production, **SQLite** if you just want to try it locally. There is no separate orchestration server, worker cluster, or queue service to deploy.

> Your agent can crash mid-run. CRAWLOS makes sure it continues from where it stopped — without repeating a tool call, charging twice, or running an orchestrator.

## Why CRAWLOS?

- **Built for agents that touch real systems.** Durable tool calls, per-run budgets, human approval gates and replayable executions are first-class primitives, not glue code.
- **Agent-agnostic.** Works with LangGraph, OpenAI Agents SDK, PydanticAI or plain Python. CrawlOS is the execution layer underneath your agent framework, not another framework.
- **Reliability without rearchitecture.** Add two decorators to existing Python code; workflows stay ordinary functions in your codebase.
- **One durable primitive for many needs.** Workflows, background queues, cron schedules, waits, notifications and exactly-once event handling all use the same checkpoint log.
- **Small operational surface.** `pip install`, a database URL, and `CRAWLOS.launch()` — that is the whole runtime.

## Features

- [x] **Durable tool calls** - `@CRAWLOS.tool()` checkpoints every call once per run; replays reuse the recorded result, and `CRAWLOS.idempotency_key` gives each call a stable provider idempotency key, including across `durable_retries=True` attempts.
- [x] **Durable LLM calls** - `@CRAWLOS.llm()` and `CRAWLOS.call_llm()` / `call_llm_async()` checkpoint model responses (including streamed chunks) and charge token usage and cost to the run's budget, with provider auto-detection for OpenAI, Anthropic, Google and Bedrock.
- [x] **Durable agent loop** - `CRAWLOS.run_agent()` / `run_agent_async()` runs a model-agnostic tool-calling loop inside a workflow: every model turn and tool call is checkpointed and budgeted, `max_steps` bounds the loop, and `approve_tools` gates sensitive calls behind human approval. Pass `history` to continue a multi-turn conversation across runs. OpenAI, Anthropic and plain-dict responses are normalized automatically; `parallel_tool_calls=True` runs multiple tool calls from one turn concurrently in async workflows, and the built-in `openai_model` / `anthropic_model` adapters plug the official SDKs straight into the loop.
- [x] **Durable budgets** - cap tokens, cost, tool calls and wall-clock duration per run, with `on_exceed="fail"`, `"pause"` (resume via `CRAWLOSClient.extend_budget`, optionally parked with `pause_suspend=True`) or `"cancel"`.
- [x] **Human-in-the-loop** — `CRAWLOS.await_approval()` / `await_approval_async()` pauses until `CRAWLOSClient.approve()` / `reject()`; timeouts can deny or fail, and `suspend=True` parks the workflow instead of holding a thread.
- [x] **Time travel** — fork a run from any step to replay it after a fix, optionally with replacement input (`fork --input`).
- [x] **Framework adapters** — expose durable tools to the OpenAI Agents SDK with `crawlos.integrations.openai_agents.crawlos_tools()`, to LangGraph/LangChain with `crawlos.integrations.langgraph.crawlos_tools()`, to PydanticAI with `crawlos.integrations.pydantic_ai.crawlos_tools()`, or export raw schemas for any LLM API.
- [x] **MCP tools** — connect to Model Context Protocol servers with `crawlos.integrations.mcp.mcp_session()` (stdio or streamable HTTP/SSE) and register their tools as durable, budgeted tools with `mcp_tools()`.
- [x] **Durable workflows and steps** — automatic recovery from the last completed step after any failure or restart.
- [x] **Durable queues** — background tasks with concurrency limits, rate limits, timeouts, deduplication and priorities.
- [x] **Exactly-once event processing** — use an event ID as an idempotency key to start a workflow once per event.
- [x] **Durable scheduling and sleep** — cron expressions and sleeps that survive process restarts, even for days or weeks.
- [x] **Notifications** — `send()` / `recv()` with durability and timeouts for waiting on external systems.
- [x] **Programmatic management** — list, inspect, cancel, resume and fork workflow executions from code or the CLI.
- [x] **Async, validation and observability** — async workflows, Pydantic argument validation, OpenTelemetry, Kafka consumers and Durable Objects.

## Durable agents

A handful of primitives turn a workflow into an agent run you can trust in production:

```python
from crawlos import CRAWLOS

@CRAWLOS.tool(
    description="Look up an order by ID",
    parameters={
        "type": "object",
        "properties": {"order_id": {"type": "string"}},
        "required": ["order_id"],
    },
)
def lookup_order(order_id: str) -> dict:
    return {"order_id": order_id, "amount": 149.90}

@CRAWLOS.tool(description="Issue a refund for an order")
def issue_refund(order_id: str, amount: float) -> str:
    return f"refund-{order_id}"

@CRAWLOS.workflow(budget={"max_tool_calls": 5, "max_cost_usd": 0.10, "max_tokens": 4000})
def refund_agent(order_id: str) -> str:
    order = CRAWLOS.call_tool("lookup_order", {"order_id": order_id})
    CRAWLOS.record_usage(tokens=120, cost_usd=0.002)
    if not CRAWLOS.await_approval(
        f"refund-{order_id}", timeout_seconds=3600, prompt="Approve refund?"
    ):
        return "rejected"
    return CRAWLOS.call_tool(
        "issue_refund", {"order_id": order_id, "amount": order["amount"]}
    )
```

- **Durable tools:** each call is checkpointed; a crash after the call does not execute it again. `CRAWLOS.call_tool(name, arguments)` dispatches model-requested calls by name. Inside a tool or step, `CRAWLOS.tool_call_id` (alias `CRAWLOS.idempotency_key`) is a stable `"<workflow_id>:<step_id>"` key to pass to external providers; it survives replays and `@CRAWLOS.tool(durable_retries=True)` retries.
- **Tool schemas:** `@CRAWLOS.tool(description=..., parameters=...)` plus `CRAWLOS.tool_schemas("openai" | "anthropic")` gives your model the function definitions.
- **Durable LLM calls:** `@CRAWLOS.llm(provider="auto")` or `CRAWLOS.call_llm(fn, ...)` / `await CRAWLOS.call_llm_async(fn, ...)` runs the model call inside a checkpointed step, so a replay or recovered run returns the recorded response instead of calling the model (or paying) again. With an active budget, usage is extracted from OpenAI, Anthropic, Google (Gemini) or Bedrock responses — `provider="auto"` detects the format, and streamed chunk lists are supported — and charged as tokens; pass `input_cost_per_1m` / `output_cost_per_1m` to also charge USD cost. Sync, async and generator functions work; generators are materialized in the step and replay chunk-by-chunk. Set `record_usage=False` to skip charging; a response without usage raises only while a budget is active. In async workflow bodies with a budget, define the LLM function as `async def` or use `call_llm_async` (sync calls raise a clear error). See [`examples/durable_llm_agent.py`](./examples/durable_llm_agent.py).
- **Budget guard:** set a per-run default with `@CRAWLOS.workflow(budget={...})` or override it with `CRAWLOS.set_budget(...)`; `record_usage(...)` and every tool call persist usage and enforce `max_tokens`, `max_cost_usd`, `max_tool_calls` and `max_duration_seconds` (using a replay-safe clock). `on_exceed` selects `"fail"` (default, raises `CRAWLOSBudgetExceededError`), `"pause"` (wait durably up to `pause_timeout_seconds` for an operator; pass `pause_suspend=True` to park the workflow instead of holding a thread) or `"cancel"` (cancel the workflow). Child workflows started from a budgeted run inherit its budget and charge the same shared usage counter, so limits, pause and cancel cover the whole run; a child that declares its own budget (decorator or `set_budget`) gets an independent budget for itself and its descendants. `CRAWLOS.record_llm_usage(response, input_cost_per_1m=..., output_cost_per_1m=...)` extracts token usage from OpenAI/Anthropic responses. Resume a paused run with `CRAWLOSClient.extend_budget(id, add={"max_cost_usd": 0.25}, approver="...", note="...")` or `crawlos workflow budget <id> --extend max_cost_usd=0.25 --approver ... --note ...`; inspect it with `CRAWLOSClient.get_budget(id)` or `crawlos workflow budget <id>` (works for a child workflow too, resolving its shared budget). Async workflow bodies use the `_async` variants (`set_budget_async`, `record_usage_async`, `record_llm_usage_async`, `get_budget_async`, `await_approval_async`) and must define tools as `async def` and `await` them; calling a sync tool or sync budget API there raises a clear error instead of blocking the event loop. A `pause` request raised from inside a step (rather than the workflow body) cannot wait durably and fails the run.
- **Approvals:** `await_approval(topic, prompt=..., details=..., suspend=False)` records a pending request and waits durably; pass `suspend=True` to park the workflow in the database while waiting (requires suspend mode), or use `await_approval_async` in async bodies. Resolve it with `CRAWLOSClient.approve(workflow_id, topic)` / `reject(...)` and inspect it with `CRAWLOSClient.list_approvals(id)` or `crawlos workflow approvals <id>`.
- **Durable agent loop:** `CRAWLOS.run_agent(model, prompt, ...)` (or `await CRAWLOS.run_agent_async(...)`) drives the tool-calling loop for you inside a `@CRAWLOS.workflow()`: `model(messages, tools)` is checkpointed as a durable LLM step (so replays never call the model twice), each requested tool runs through `CRAWLOS.call_tool`, and `max_steps` bounds the loop. Pass `approve_tools=["issue_refund"]` to pause for `CRAWLOS.await_approval` before sensitive calls — a rejected call is fed back to the model as an error result instead of running. `parse_agent_turn` normalizes plain dicts (`{"tool_calls": [...]}` / `{"final": ...}`), OpenAI Chat Completions, OpenAI Responses API outputs and Anthropic Messages; tool exceptions are returned to the model by default (`on_tool_error="return"`), while budget errors always propagate. In async workflows, `parallel_tool_calls=True` runs multiple tool calls from one model turn concurrently and feeds the results back in call order (approvals are still requested sequentially). Use `return_transcript=True` for an `AgentResult` with the full message transcript, step count and tool-call count. To continue a conversation across runs, pass the previous result's `messages` back as `history` (it is validated and copied, never mutated; tool call ids stay unique across turns, and a given `system_prompt` replaces a leading system message in `history`). See [`examples/durable_agent.py`](./examples/durable_agent.py) and [`examples/durable_chat_agent.py`](./examples/durable_chat_agent.py).
- **Model provider adapters:** `crawlos.integrations.openai` (`openai_model` / `openai_model_async`) and `crawlos.integrations.anthropic` (`anthropic_model` / `anthropic_model_async`) turn the official OpenAI and Anthropic SDK clients into `model(messages, tools)` callables for the agent loop: pass a configured client or let the adapter create one from the standard environment variables, and it converts tool schemas and the OpenAI-style transcript into the provider's format (Anthropic `tool_use` / `tool_result` blocks and top-level `system`). Model calls remain checkpointed and budgeted. See [`examples/durable_agent_providers.py`](./examples/durable_agent_providers.py) (`pip install 'crawlos[openai]'` / `pip install 'crawlos[anthropic]'`).
- **Time travel:** `crawlos workflow fork <id> --step N` restarts a run from a chosen step after deploying a fix. Pass `--input '{"args": [...], "kwargs": {...}}'` (or a JSON list for positional args / JSON object for kwargs) to replay with different input; steps before `--step` keep their checkpoints, steps from `--step` on run with the new input. The same override is available as `input=` on `CRAWLOS.fork_workflow` / `CRAWLOSClient.fork_workflow` (and their `_async` variants).
- **OpenAI Agents SDK:** `from crawlos.integrations.openai_agents import crawlos_tools` wraps your `@CRAWLOS.tool` functions as `FunctionTool`s for `agents.Agent(tools=crawlos_tools())`. Tool calls the model makes still run through the durable tool wrapper, so they are checkpointed and budgeted. See [`examples/openai_agents_agent.py`](./examples/openai_agents_agent.py) (`pip install openai-agents`).
- **LangGraph / LangChain:** `from crawlos.integrations.langgraph import crawlos_tools` wraps your `@CRAWLOS.tool` functions as `StructuredTool`s for LangGraph agents and nodes (e.g. `create_react_agent(model, crawlos_tools())`). Calls run through the same durable wrapper and count against the run's budget. See [`examples/langgraph_agent.py`](./examples/langgraph_agent.py) (`pip install langchain-core langgraph`).
- **PydanticAI:** `from crawlos.integrations.pydantic_ai import crawlos_tools` wraps your `@CRAWLOS.tool` functions as PydanticAI `Tool`s for `Agent(model, tools=crawlos_tools())`; the argument schema comes from the function signature. Calls run through the same durable wrapper and count against the run's budget. See [`examples/pydantic_ai_agent.py`](./examples/pydantic_ai_agent.py) (`pip install pydantic-ai`).
- **MCP (Model Context Protocol):** `from crawlos.integrations.mcp import mcp_session, mcp_tools` opens and initializes a session (`mcp_session({"command": "python", "args": ["server.py"]})` for stdio, or `mcp_session({"url": "https://...", "transport": "sse", "headers": {...}})` for remote servers, default `streamable-http`) and registers the server's tools as durable `@CRAWLOS.tool` wrappers (`mcp_tools(session, prefix="fs_", names=[...])`). Calls are checkpointed once per run, count against `max_tool_calls`, and appear in `CRAWLOS.tool_schemas()` for any LLM; results are plain dicts with `isError`, `content` and optional `structuredContent`. Keep the session open while its tools may be called. See [`examples/mcp_agent.py`](./examples/mcp_agent.py) (`pip install 'crawlos[mcp]'`).

Runnable examples (SQLite, most with no API keys): [`examples/`](./examples/README.md).

## Quickstart

### 1. Install

Python 3.10 or newer is required.

```bash
git clone https://github.com/miguellzzz72-source/CrawlOS.git
cd CrawlOS
python -m pip install -e .
```

### 2. Write a workflow

Create `hello.py`:

```python
from crawlos import CRAWLOS

# No database URL? CRAWLOS uses a local SQLite file.
# For Postgres: {"name": "hello-crawlos", "system_database_url": "postgresql+psycopg://user:pass@localhost:5432/mydb"}
CRAWLOS(config={"name": "hello-crawlos"})


@CRAWLOS.step()
def charge(card: str, amount: int) -> str:
    print(f"Charging {card} for {amount}")
    return f"payment-{amount}"


@CRAWLOS.workflow()
def checkout(card: str) -> str:
    return charge(card, 42)


if __name__ == "__main__":
    CRAWLOS.launch()
    handle = CRAWLOS.start_workflow(checkout, "4111-1111")
    print("Result:", handle.get_result())
```

### 3. Run it

```bash
python hello.py
```

```text
Charging 4111-1111 for 42
Result: payment-42
```

If the process is killed after `charge()` commits — during a deploy or a server restart, for example — the next run replays the workflow and reuses the stored result instead of charging twice. Failures are checkpointed too, so a crashed workflow does not silently disappear. That is durable execution in one file.

### 4. Use Postgres in production

Set `system_database_url` in the config or export `CRAWLOS_SYSTEM_DATABASE_URL`. For Docker, the CLI can start a local Postgres instance:

```bash
export PGPASSWORD=crawlos
crawlos postgres start
crawlos migrate
```

## Core concepts

| Concept | What it is |
| --- | --- |
| **Workflow** | A `@CRAWLOS.workflow()` function. Its body is deterministic orchestration and can be replayed. |
| **Step** | A `@CRAWLOS.step()` function. Side effects live here; each return value or error is checkpointed in the database. |
| **Handle** | Returned by `start_workflow()` / `enqueue_workflow()`; use it to wait for results or cancel a run. |
| **Queue** | A durable list of workflows backed by database rows, with flow-control settings. |
| **System database** | The Postgres (or SQLite) database holding checkpoints, queues, schedules and notifications. |
| **Client** | `CRAWLOSClient` reads and manages workflow executions from code outside the application. |

## Beyond the basics

### Durable queues

Enqueue work from a workflow and wait for all results. If the parent crashes, CRAWLOS remembers every child.

```python
CRAWLOS.register_queue("emails", worker_concurrency=8)


@CRAWLOS.step()
def send_email(address: str) -> str:
    return f"sent to {address}"


@CRAWLOS.workflow()
def send_many(addresses: list[str]) -> list[str]:
    handles = [
        CRAWLOS.enqueue_workflow("emails", send_email, address)
        for address in addresses
    ]
    return [handle.get_result() for handle in handles]
```

### Scheduling and durable sleep

```python
from datetime import datetime
from typing import Any


@CRAWLOS.workflow()
def report(scheduled_time: datetime, context: Any) -> None:
    print("Running report", scheduled_time)


@CRAWLOS.workflow()
def reminder(email: str) -> None:
    send_email(email)
    CRAWLOS.sleep(86400)  # survives restarts
    send_email(email)


CRAWLOS.launch()
CRAWLOS.apply_schedules([
    {
        "schedule_name": "daily-report",
        "workflow_fn": report,
        "schedule": "0 9 * * *",
    }
])
```

### Exactly-once events and notifications

```python
from crawlos import SetWorkflowID


def handle_webhook(event_id: str, payload: dict) -> None:
    with SetWorkflowID(event_id):
        CRAWLOS.start_workflow(process_event, payload)


@CRAWLOS.workflow()
def billing() -> str:
    status = CRAWLOS.recv("payment-status", timeout_seconds=3600)
    return status or "timeout"
```

### Managing workflows from code

```python
from crawlos import CRAWLOSClient

client = CRAWLOSClient(
    system_database_url="postgresql+psycopg://user:pass@localhost:5432/mydb"
)
for workflow in client.list_workflows(status="ERROR"):
    print(workflow.workflow_id, workflow.status)
```

## How it works

1. **Launch.** `CRAWLOS.launch()` connects to the system database, applies migrations and starts background workers.
2. **Record.** Before a step runs, CRAWLOS writes its intent to the database. After it finishes, the result (or error) is written as well.
3. **Replay.** On restart, a workflow re-executes its body from the beginning, but already-recorded steps return their stored results instead of running again. This is why non-deterministic work belongs in steps, not in the workflow body.
4. **Coordinate.** Queues, schedules, notifications and events use the same database state, so no external broker is needed.

The system database schema lives in `crawlos/_schemas/`. Set `run_migrations=False` if schema changes must be applied out of band with `crawlos migrate`.

## CLI

| Command | Purpose |
| --- | --- |
| `crawlos version` | Show the CLI version. |
| `crawlos init <name>` | Scaffold a new application from a template. |
| `crawlos start` | Run the start commands from `crawlos-config.yaml`. |
| `crawlos migrate` | Create or migrate CRAWLOS system tables and run custom `database.migrate` commands. |
| `crawlos reset` | Reset the CRAWLOS system database. |
| `crawlos rename-application` | Re-own system database rows after an application rename. |
| `crawlos workflow list` | List workflow executions. |
| `crawlos workflow get <id>` | Show the status of one execution. |
| `crawlos workflow steps <id>` | Inspect the steps of an execution. |
| `crawlos workflow cancel <id>` | Cancel a workflow so it is no longer automatically retried. |
| `crawlos workflow resume <id>` | Resume a cancelled workflow. |
| `crawlos workflow fork <id> --step N` | Fork a run from a step (optionally with `--input` overrides). |
| `crawlos workflow budget <id>` | Show or extend (`--extend`) the durable budget of a run. |
| `crawlos workflow approvals <id>` | List approval requests recorded for a workflow. |
| `crawlos workflow queue list` | List queued workflows. |
| `crawlos postgres start` / `stop` | Manage a local Postgres container via Docker. |

Run `crawlos --help` for all commands and options.

## Configuration

```yaml
# crawlos-config.yaml
name: my-app
language: python
system_database_url: ${CRAWLOS_SYSTEM_DATABASE_URL}
runtimeConfig:
  start:
    - "python main.py"
```

Environment variables in `${...}` are substituted at load time. The full schema is in [`config.schema.json`](./crawlos/config.schema.json).

## Compared with other systems

<details>
<summary><strong>CRAWLOS vs. Temporal</strong></summary>

Both provide durable execution. Temporal is an externally orchestrated server with workers; CRAWLOS is a library that uses your Postgres database as its checkpoint log.

Use **CRAWLOS** when you want durability with minimal rearchitecting and already run Postgres. Use **Temporal** when you do not want Postgres in the stack or need a language CRAWLOS does not support.

</details>

<details>
<summary><strong>CRAWLOS vs. Celery / BullMQ</strong></summary>

Celery and BullMQ are excellent queues backed by Redis, but they do not give a caller a durable workflow that enqueues tasks and waits for their results. CRAWLOS queues are database-backed and integrate with workflow checkpoints.

Use **CRAWLOS** when reliability across failures matters more than raw throughput. Use **Celery / BullMQ** for very high throughput when durability is not required.

</details>

<details>
<summary><strong>CRAWLOS vs. Airflow</strong></summary>

Airflow is a batch-oriented platform with many connectors and explicit DAGs. CRAWLOS workflows are ordinary Python code served directly by your application, with no cluster to operate.

Use **CRAWLOS** for application-level workflows and real-time pipelines. Use **Airflow** when its connector ecosystem is what you need.

</details>

## Contributing

Bug reports, feature requests and pull requests are welcome. Start with [CONTRIBUTING.md](./CONTRIBUTING.md), [DEVELOPING.md](./DEVELOPING.md) for the local test setup, and [CODE_OF_CONDUCT.md](./CODE_OF_CONDUCT.md).

Open an issue at [github.com/miguellzzz72-source/CrawlOS/issues](https://github.com/miguellzzz72-source/CrawlOS/issues).

## License

MIT — see [LICENSE](./LICENSE).
