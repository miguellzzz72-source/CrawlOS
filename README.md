# CRAWLOS

**CRAWLOS Python is under construction! 🚧🚧🚧 Check back regularly for updates, release coming in mid-September!**

CRAWLOS is a **Python library** for building durable and scalable applications.

You want to use CRAWLOS in your application because you need:

- **Resilience to any failure**.  If your app is interrupted for any reason, it automatically resumes from where it left off.  Reliable message delivery is built in. Idempotency is built in.
- **Reliable event processing**. Need to consume Kafka events exactly-once? Just add one line of code to your app. Need to run a task exactly once per hour, day, or month? Just one more line of code.
- **Built-in observability**. Automatically emit [OpenTelemetry](https://opentelemetry.io/)-compatible logs and traces from any application. Query your app's history from the command line or with SQL.
- **Blazing-fast, developer-friendly serverless**.  Develop your project locally and run it anywhere. When you're ready, [deploy it for free to CRAWLOS Cloud](https://docs.crawlos.dev/getting-started/quickstart#deploying-to-crawlos-cloud) and we'll host it for you, [25x faster](https://www.crawlos.dev/blog/crawlos-vs-aws-step-functions-benchmark) and [15x cheaper](https://www.crawlos.dev/blog/crawlos-vs-lambda-cost) than AWS Lambda.

## Getting Started

To try out the latest pre-release version, install with:

```shell
pip install --pre crawlos
```

## Documentation

Coming soon! 🚧

But we have some cool demo apps for you to check out: [https://github.com/miguellzzz72-source/crawlos-demo-apps/tree/main/python](https://github.com/miguellzzz72-source/crawlos-demo-apps/tree/main/python)

## Main Features

Here are some of the core features of CRAWLOS:

| Feature                                                                       | Description
| ----------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| [Transactions](https://www.crawlos.dev/crawlosthon)                                      | Easily and safely query your application database using [SQLAlchemy](https://www.sqlalchemy.org/) or raw SQL.
| [Workflows](https://www.crawlos.dev/crawlosthon)                                         | Reliable workflow orchestration&#8212;resume your program after any failure.
| [Idempotency](https://www.crawlos.dev/crawlosthon)                                       | Automatically make any request idempotent, so your requests happen exactly once.
| [Authentication and Authorization](https://www.crawlos.dev/crawlosthon)                  | Secure your HTTP endpoints so only authorized users can access them.
| [Kafka Integration](https://www.crawlos.dev/crawlosthon)                                 | Consume Kafka messages exactly-once with transactions or workflows.
| [Scheduled Workflows](https://www.crawlos.dev/crawlosthon)                               | Schedule your workflows to run exactly-once per time interval with cron-like syntax.
| [Self-Hosting](https://www.crawlos.dev/crawlosthon)                                      | Host your applications anywhere, as long as they have a Postgres database to connect to.

And CRAWLOS Cloud:

| Feature                                                                       | Description
| ----------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| [Serverless App Deployment](https://docs.crawlos.dev/cloud-tutorials/application-management)      | Deploy apps to CRAWLOS Cloud in minutes.
| [Interactive Time Travel](https://docs.crawlos.dev/cloud-tutorials/interactive-timetravel)        | Query your application database as of any past point in time.
| [Cloud Database Management](https://docs.crawlos.dev/cloud-tutorials/database-management)         | Provision cloud Postgres instances for your applications. Alternatively, [bring your own database](https://docs.crawlos.dev/cloud-tutorials/byod-management).
| [Built-in Observability](https://docs.crawlos.dev/cloud-tutorials/monitoring-dashboard)           | Built-in log capture, request tracing, and dashboards.

## Community

If you're interested in building with us, please star our repository and join our community on [Discord](https://discord.gg/fMwQjeW5zg)!
If you see a bug or have a feature request, don't hesitate to open an issue here on GitHub.
If you're interested in contributing, check out our [contributions guide](./CONTRIBUTING.md).
