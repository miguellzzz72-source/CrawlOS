
<div align="center">

# CRAWLOS: A Lightweight Durable Execution Library Built on Postgres

#### [Documentation](https://docs.crawlos.dev/) &nbsp;&nbsp;•&nbsp;&nbsp;  [Examples](https://docs.crawlos.dev/examples) &nbsp;&nbsp;•&nbsp;&nbsp; [Github](https://github.com/miguellzzz72-source) &nbsp;&nbsp;•&nbsp;&nbsp; [Discord](https://discord.com/invite/jsmC6pXGgX)
</div>

---

CRAWLOS is a Python library for **ultra-lightweight durable execution**.
For example:

```python
@CRAWLOS.step()
def step_one():
    ...

@CRAWLOS.step()
def step_two():
    ...

@CRAWLOS.workflow()
def workflow()
    step_one()
    step_two()
```

Durable execution means your program is **resilient to any failure**.
If it is ever interrupted or crashes, all your workflows will automatically resume from the last completed step.
Durable execution helps solve many common problems:

- Orchestrating long-running or business-critical workflows so they seamlessly recover from any failure.
- Running reliable background jobs with no timeouts.
- Processing incoming events (e.g. from Kafka) exactly once.
- Running a fault-tolerant distributed task queue.
- Running a reliable cron scheduler.
- Operating an AI agent, or anything that connects to an unreliable or non-deterministic API.

What’s unique about CRAWLOS's implementation of durable execution is that it’s implemented in a **lightweight library** that’s **totally backed by Postgres**.
To use CRAWLOS, just `pip install` it and annotate your program with CRAWLOS decorators.
Under the hood, those decorators store your program's execution state (which workflows are currently executing and which steps they've completed) in a Postgres database.
If your program crashes or is interrupted, they automatically recover its workflows from their stored state.
So all you need to use CRAWLOS is Postgres&mdash;there are no other dependencies you have to manage, no separate workflow server.

One big advantage of this approach is that you can add CRAWLOS to **any** Python application&mdash;**it’s just a library**.
You can use CRAWLOS to add reliable background jobs or cron scheduling or queues to your app with no external dependencies except Postgres.

## Getting Started

Install and configure with:

```shell
python3 -m venv crawlos-example/.venv
cd crawlos-example
source .venv/bin/activate
pip install crawlos
crawlos init --config
```

Then, try it out with this simple program:

```python
from fastapi import FastAPI
from crawlos import CRAWLOS

app = FastAPI()
CRAWLOS(fastapi=app)

@CRAWLOS.step()
def step_one():
    print("Step one completed!")

@CRAWLOS.step()
def step_two():
    print("Step two completed!")

@CRAWLOS.workflow()
def crawlos_workflow():
    step_one()
    for _ in range(5):
        print("Press Control + C twice to stop the app...")
        CRAWLOS.sleep(1)
    step_two()

@app.get("/")
def fastapi_endpoint():
    crawlos_workflow()
```

Save the program into `main.py` and start it with `fastapi run`.
Visit `localhost:8000` in your browser to start the workflow.
When prompted, press `Control + C` (You may need to press `Control + C` twice quickly, or press `Control + \`, if `Control + C` is not effective in your environment) to force quit your application.
It should crash midway through the workflow, having completed step one but not step two.
Then, restart your app with `fastapi run`.
It should resume the workflow from where it left off, completing step two without re-executing step one.

To learn how to build more complex workflows, see the [programming guide](https://docs.crawlos.dev/python/programming-guide) or [examples](https://docs.crawlos.dev/examples).

## Documentation

[https://docs.crawlos.dev](https://docs.crawlos.dev)

## Examples


- [**AI-Powered Slackbot**](https://docs.crawlos.dev/python/examples/rag-slackbot) &mdash; A Slackbot that answers questions about previous Slack conversations, using CRAWLOS to durably orchestrate its RAG pipeline.
- [**Widget Store**](https://docs.crawlos.dev/python/examples/widget-store) &mdash; An online storefront that uses CRAWLOS durable workflows to be resilient to any failure.
- [**Scheduled Reminders**](https://docs.crawlos.dev/python/examples/scheduled-reminders) &mdash; In just three lines of code, schedule an email to send days, weeks, or months in the future.

More examples [here](https://docs.crawlos.dev/examples)!

## Community

If you're interested in building with us, please star our repository and join our community on [Discord](https://discord.gg/fMwQjeW5zg)!
If you see a bug or have a feature request, don't hesitate to open an issue here on GitHub.
If you're interested in contributing, check out our [contributions guide](./CONTRIBUTING.md).
