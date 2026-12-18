<div align="center">

# CRAWLOS

**Durable execution for Python. No orchestrator, no message broker, no extra infrastructure.**

[![Tests](https://github.com/miguellzzz72-source/CrawlOS/actions/workflows/unit-test.yml/badge.svg)](https://github.com/miguellzzz72-source/CrawlOS/actions/workflows/unit-test.yml)
![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](./LICENSE)

**English** · [Português](./README.pt-BR.md)

[Quickstart](#quickstart) · [Features](#features) · [How it works](#how-it-works) · [CLI](#cli) · [Contributing](./CONTRIBUTING.md)

</div>

---

## What is CRAWLOS?

CRAWLOS is a Python library that makes ordinary functions **restartable**. You decorate a function as a workflow and its side effects as steps. CRAWLOS checkpoints each step in a database and, after a crash, replays the workflow from the last completed step instead of running it all over again.

The infrastructure requirement is a database: **Postgres** in production, **SQLite** if you just want to try it locally. There is no separate orchestration server, worker cluster, or queue service to deploy.

> When a process dies halfway through a payment, the hard part is not retrying a request — it is knowing which requests already succeeded. CRAWLOS gives your program that memory.

## Why CRAWLOS?

- **Reliability without rearchitecture.** Add two decorators to existing Python code; workflows stay ordinary functions in your codebase.
- **One durable primitive for many needs.** Workflows, background queues, cron schedules, waits, notifications and exactly-once event handling all use the same checkpoint log.
- **Your data stays in your database.** Workflow state is stored in tables you can query with SQL, and are manageable from the `CRAWLOSClient` API.
- **Small operational surface.** `pip install`, a database URL, and `CRAWLOS.launch()` — that is the whole runtime.

## Features

- [x] **Durable workflows and steps** — automatic recovery from the last completed step after any failure or restart.
- [x] **Durable queues** — background tasks with concurrency limits, rate limits, timeouts, deduplication and priorities.
- [x] **Exactly-once event processing** — use an event ID as an idempotency key to start a workflow once per event.
- [x] **Durable scheduling and sleep** — cron expressions and sleeps that survive process restarts, even for days or weeks.
- [x] **Notifications** — `send()` / `recv()` with durability and timeouts for waiting on external systems.
- [x] **Programmatic management** — list, inspect, cancel, resume and fork workflow executions from code or the CLI.
- [x] **Async, validation and observability** — async workflows, Pydantic argument validation, OpenTelemetry, Kafka consumers and Durable Objects.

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
| `crawlos init <name>` | Scaffold a new application from a template. |
| `crawlos start` | Run the start commands from `crawlos-config.yaml`. |
| `crawlos migrate` | Create or migrate CRAWLOS system tables. |
| `crawlos workflow list` | List workflow executions. |
| `crawlos workflow get <id>` | Show the status of one execution. |
| `crawlos workflow steps <id>` | Inspect the steps of an execution. |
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

Environment variables in `${...}` are substituted at load time. The full schema is in [`crawlos-config.schema.json`](./crawlos/crawlos-config.schema.json).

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
