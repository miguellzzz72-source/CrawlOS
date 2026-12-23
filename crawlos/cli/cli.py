import json
import logging
import os
import platform
import signal
import subprocess
import typing
from os import path
from typing import Any, List, Optional

import click
import sqlalchemy as sa

from crawlos._context import SetWorkflowID
from crawlos.cli.migration import (
    print_crawlos_migrations,
    print_crawlos_user_role_sql,
    run_crawlos_database_migrations,
)

from .._client import CRAWLOSClient
from .._config import _app_name_to_db_name, _is_valid_app_name, load_config
from .._error import CRAWLOSInitializationError
from .._logger import crawlos_logger, init_logger
from .._postgres_docker import start_docker_pg, stop_docker_pg
from .._sys_db import DEFAULT_RENAME_BATCH_SIZE, SystemDatabase
from .._sys_db_postgres import PostgresSystemDatabase
from .._utils import GlobalParams
from ..cli._github_template import create_template_from_github
from ._template_init import copy_template, get_project_name, get_templates_directory


class DefaultEncoder(json.JSONEncoder):
    def default(self, obj: Any) -> str:
        return str(obj)


class OrderedGroup(click.Group):
    """A group that lists commands in declaration order; click sorts alphabetically."""

    def list_commands(self, ctx: click.Context) -> List[str]:
        return list(self.commands)


def _resolve_db_url(*, system_database_url: Optional[str]) -> Optional[str]:
    """
    Get the system database URL to use for the CRAWLOS application.
    Order of precedence:
    - In CRAWLOS Cloud, use the environment variable provided.
    - Use the database URL argument if provided.
    - If the `crawlos-config.yaml` file is present, use the database URL from it.

    Otherwise fallback to the same SQLite Postgres URL than the CRAWLOS library.
    Note that for the latter to be possible, a configuration file must have been found, with an application name set.

    Returns None if no URL can be resolved.
    """
    crawlos_logger.setLevel(logging.WARNING)  # The CLI should not emit INFO logs
    if GlobalParams.crawlos_cloud:
        system_database_url = os.environ.get("CRAWLOS_SYSTEM_DATABASE_URL")
        assert system_database_url
        return system_database_url
    if system_database_url:
        return system_database_url
    else:
        # Load from config file if present
        try:
            config = load_config()
            configured_url = config.get("system_database_url")
            if configured_url:
                return configured_url
            else:
                _sys_db_name = _app_name_to_db_name(config["name"])
                # Fallback on the same defaults than the CRAWLOS library
                return f"sqlite:///{_sys_db_name}.sqlite"
        except (FileNotFoundError, OSError):
            return None
        except CRAWLOSInitializationError as e:
            raise click.ClickException(str(e))


def _get_db_url(
    *, system_database_url: Optional[str], allow_sharded: bool = False
) -> str:
    """Like _resolve_db_url, but exits when no database URL can be resolved, or when it
    names a sharded system database and the command doesn't support one."""
    url = _resolve_db_url(system_database_url=system_database_url)
    if url is None:
        click.echo(
            f"Error: Missing database URL: please set it using CLI flags or your crawlos-config.yaml file.",
            err=True,
        )
        raise click.exceptions.Exit(code=1)
    if not allow_sharded and _is_sharded(url):
        click.echo(
            "Error: this command does not support a sharded system database; "
            "only `crawlos migrate` does.",
            err=True,
        )
        raise click.exceptions.Exit(code=1)
    return url


def _is_sharded(system_database_url: str) -> bool:
    """Whether the configuration enables sharding or the database holds a sharded schema."""
    try:
        if load_config().get("sharding"):
            return True
    except Exception:
        pass
    if system_database_url.startswith("sqlite"):
        return False
    return PostgresSystemDatabase.holds_sharded_schema(system_database_url)


@click.group(
    cls=OrderedGroup,
    no_args_is_help=False,
    context_settings={"show_default": True},
)
def app() -> None:
    pass


workflow = OrderedGroup(
    name="workflow", help="Manage CRAWLOS workflows", no_args_is_help=False
)
queue = OrderedGroup(
    name="queue", help="Manage enqueued workflows", no_args_is_help=False
)
postgres = OrderedGroup(
    name="postgres",
    help="Manage local Postgres database with Docker",
    no_args_is_help=False,
)


@app.command(help="Show the version and exit")
def version() -> None:
    """Display the current version of CRAWLOS CLI."""
    click.echo(f"CRAWLOS CLI version: {GlobalParams.crawlos_version}")


@postgres.command(name="start", help="Start a local Postgres database")
def pg_start() -> None:
    start_docker_pg()


@postgres.command(name="stop", help="Stop the local Postgres database")
def pg_stop() -> None:
    stop_docker_pg()


def _on_windows() -> bool:
    return platform.system() == "Windows"


@app.command(
    help="Start your CRAWLOS application using the start commands in 'crawlos-config.yaml'"
)
def start() -> None:
    config = load_config()
    start_commands = config["runtimeConfig"]["start"]
    click.echo("Executing start commands from 'crawlos-config.yaml'")
    for command in start_commands:
        click.echo(f"Executing: {command}")

        # Run the command in the child process. `shell=True` is intentional here:
        # start commands come from the user's own crawlos-config.yaml and may use
        # shell syntax (pipes, environment expansions, command chaining).
        # On Unix-like systems, give the child its own process group so signals
        # can be forwarded to the whole group; start_new_session is portable and
        # avoids POSIX-only os.setsid / os.killpg attributes on Windows.
        process = subprocess.Popen(
            command,
            shell=True,
            text=True,
            start_new_session=not _on_windows(),
        )

        def signal_handler(signum: int, frame: Any) -> None:
            """
            Forward kill signals to children.

            When we receive a signal, send it to the entire process group of the child.
            """
            # Send the signal to the child's entire process group on POSIX.
            if not _on_windows() and process.poll() is None:
                killpg = getattr(os, "killpg", None)
                getpgid = getattr(os, "getpgid", None)
                if killpg is not None and getpgid is not None:
                    killpg(getpgid(process.pid), signum)

            # Exit
            os._exit(process.returncode if process.returncode is not None else 1)

        # Configure the single handler only on Unix-like systems.
        # TODO: Also kill the children on Windows.
        if not _on_windows():
            signal.signal(signal.SIGINT, signal_handler)
            signal.signal(signal.SIGTERM, signal_handler)
        returncode = process.wait()

        # Stop at the first failing command and exit with its code, so supervisors see the failure.
        if returncode != 0:
            click.echo(f"Start command failed with exit code {returncode}: {command}")
            # A child killed by a signal reports -N; exit with the shell convention 128+N.
            raise click.exceptions.Exit(
                returncode if returncode > 0 else 128 - returncode
            )


@app.command(
    short_help="Initialize a new CRAWLOS application from a template",
    help="Initialize a new CRAWLOS application from a template\n\nPROJECT_NAME: Specify application name",
)
@click.argument("project_name", required=False, default=None)
@click.option("--template", "-t", help="Specify template to use")
@click.option("--config", "-c", is_flag=True, help="Only add crawlos-config.yaml")
def init(
    project_name: Optional[str],
    template: Optional[str],
    config: bool,
) -> None:
    try:
        git_templates = ["crawlos-toolbox", "crawlos-app-starter"]
        templates_dir = get_templates_directory()

        project_name, template = _resolve_project_name_and_template(
            project_name=project_name,
            template=template,
            config=config,
            git_templates=git_templates,
            templates_dir=templates_dir,
        )

        if template in git_templates:
            create_template_from_github(app_name=project_name, template_name=template)
        else:
            copy_template(
                path.join(templates_dir, template), project_name, config_mode=config
            )
    except Exception as e:
        print(e)


def _resolve_project_name_and_template(
    project_name: Optional[str],
    template: Optional[str],
    config: bool,
    git_templates: List[str],
    templates_dir: str,
) -> tuple[str, str]:
    templates = git_templates + [
        x.name for x in os.scandir(templates_dir) if x.is_dir()
    ]

    if config and template is None:
        template = templates[-1]

    if template:
        if template not in templates:
            raise Exception(f"Template {template} not found in {templates_dir}")
    else:
        print("\nAvailable templates:")
        for idx, template_name in enumerate(templates, 1):
            print(f"  {idx}. {template_name}")
        while True:
            try:
                choice = int(input("\nSelect template number: "))
                if 1 <= choice <= len(templates):
                    template = templates[choice - 1]
                    break
                else:
                    print("Invalid selection. Please choose a number from the list.")
            except (KeyboardInterrupt, EOFError):
                raise click.Abort()
            except ValueError:
                print("Please enter a valid number.")

    if template in git_templates:
        if project_name is None:
            project_name = template
    else:
        if project_name is None:
            project_name = typing.cast(
                str,
                click.prompt("What is your project's name?", get_project_name()),
            )

    if not _is_valid_app_name(project_name):
        raise Exception(
            f"{project_name} is an invalid CRAWLOS app name. App names must be between 3 and 256 characters long and contain only lowercase letters, numbers, dashes, and underscores."
        )

    assert project_name is not None, "Project name cannot be None"
    assert template is not None, "Template name cannot be None"

    return project_name, template


@app.command(help="Create CRAWLOS system tables.")
@click.option(
    "--sys-db-url", "-s", "system_database_url", help="Your CRAWLOS system database URL"
)
@click.option(
    "--app-role",
    "-r",
    "application_role",
    help="The role with which you will run your CRAWLOS application",
)
@click.option(
    "--schema",
    default="crawlos",
    help='Schema name for CRAWLOS system tables. Defaults to "crawlos".',
)
@click.option(
    "--print-migrations",
    metavar="[all|NUMBER]",
    help="Print the SQL of all migrations ('--print-migrations all') or of migrations from a number onward ('--print-migrations 3') instead of running them",
)
@click.option(
    "--print-user-role",
    is_flag=True,
    help="Print the SQL granting the application role (--app-role) access to CRAWLOS system tables instead of executing it",
)
@click.option(
    "--sharding",
    is_flag=True,
    help="Create or migrate a sharded system database (requires crawlos-enterprise)",
)
def migrate(
    system_database_url: Optional[str],
    application_role: Optional[str],
    schema: Optional[str],
    print_migrations: Optional[str],
    print_user_role: bool,
    sharding: bool,
) -> None:
    if schema is None:
        schema = "crawlos"

    if print_migrations is not None or print_user_role:
        if print_migrations is not None and print_user_role:
            click.echo(
                "--print-user-role cannot be combined with --print-migrations", err=True
            )
            raise click.exceptions.Exit(code=1)
        if print_user_role and application_role is None:
            click.echo("--print-user-role requires --app-role", err=True)
            raise click.exceptions.Exit(code=1)
        if print_migrations is not None and sharding:
            # Sharded migrations also distribute tables (on Citus), which only a live run does.
            click.echo(
                "--print-migrations is not supported with --sharding; run "
                "`crawlos migrate --sharding` against the database instead",
                err=True,
            )
            raise click.exceptions.Exit(code=1)
        if print_migrations is not None:
            # Print modes never connect, so a missing database URL is fine.
            print_crawlos_migrations(
                _resolve_db_url(system_database_url=system_database_url),
                schema=schema,
                migration=print_migrations,
            )
        if print_user_role:
            assert application_role is not None
            print_crawlos_user_role_sql(schema=schema, role_name=application_role)
        return

    system_database_url = _get_db_url(
        system_database_url=system_database_url, allow_sharded=True
    )

    migrate_commands: List[str] = []
    if os.path.exists("crawlos-config.yaml"):
        try:
            config = load_config()
        except CRAWLOSInitializationError as e:
            raise click.ClickException(str(e))
        database_config = config.get("database") or {}
        migrate_commands = database_config.get("migrate") or []

    # Emit INFO logs from migrations
    init_logger()
    crawlos_logger.setLevel(logging.INFO)
    click.echo(f"Starting CRAWLOS migrations")
    click.echo(f"System database: {sa.make_url(system_database_url)}")
    click.echo(f"CRAWLOS system schema: {schema}")

    run_crawlos_database_migrations(
        system_database_url=system_database_url,
        schema=schema,
        application_role=application_role,
        sharding=sharding,
    )

    # Next, run any custom migration commands specified in the configuration
    if migrate_commands:
        click.echo("Executing migration commands from 'crawlos-config.yaml'")
        try:
            for command in migrate_commands:
                click.echo(f"Executing migration command: {command}")
                result = subprocess.run(command, shell=True, text=True)
                if result.returncode != 0:
                    click.echo(f"Migration command failed: {command}")
                    click.echo(result.stderr)
                    raise click.exceptions.Exit(1)
                if result.stdout:
                    click.echo(result.stdout.rstrip())
        except Exception as e:
            click.echo(f"An error occurred during schema migration: {e}")
            raise click.exceptions.Exit(code=1)


@app.command(help="Reset the CRAWLOS system database")
@click.option("-y", "--yes", is_flag=True, help="Skip confirmation prompt")
@click.option(
    "--sys-db-url", "-s", "system_database_url", help="Your CRAWLOS system database URL"
)
def reset(
    yes: bool,
    system_database_url: Optional[str],
) -> None:
    system_database_url = _get_db_url(system_database_url=system_database_url)
    if not yes:
        confirm = click.confirm(
            "This command resets your CRAWLOS system database, deleting metadata about past workflows and steps. Are you sure you want to proceed?"
        )
        if not confirm:
            click.echo("Operation cancelled.")
            raise click.exceptions.Exit()
    try:
        SystemDatabase.reset_system_database(system_database_url)
    except (click.ClickException, click.exceptions.Exit):
        raise
    except Exception as e:
        click.echo(f"Error resetting system database: {str(e)}", err=True)
        raise click.exceptions.Exit(code=1)


@app.command(
    name="rename-application",
    help="Re-own a system database's rows after an application is renamed",
)
@click.option("-y", "--yes", is_flag=True, help="Skip confirmation prompt")
@click.option(
    "--sys-db-url", "-s", "system_database_url", help="Your CRAWLOS system database URL"
)
@click.option(
    "--from",
    "-f",
    "old_name",
    help="The application's previous name. Omit to only adopt unclaimed rows.",
)
@click.option(
    "--to",
    "-t",
    "new_name",
    required=True,
    help="The application that ends up owning the rows",
)
@click.option(
    "--adopt-unclaimed-rows",
    is_flag=True,
    help="Also take rows no application owns (application_name=NULL)",
)
@click.option(
    "--batch-size",
    type=int,
    default=DEFAULT_RENAME_BATCH_SIZE,
    help="Workflows and steps re-owned per transaction",
)
@click.option(
    "--schema",
    default="crawlos",
    help='Schema name for CRAWLOS system tables. Defaults to "crawlos".',
)
def rename_application(
    yes: bool,
    system_database_url: Optional[str],
    old_name: Optional[str],
    new_name: str,
    adopt_unclaimed_rows: bool,
    batch_size: int,
    schema: Optional[str],
) -> None:
    sources = []
    if old_name:
        sources.append(f"'{old_name}'s rows")
    if adopt_unclaimed_rows:
        sources.append("rows no application owns")
    if not sources:
        raise click.UsageError(
            "Nothing to re-own: pass --from, --adopt-unclaimed-rows, or both."
        )
    system_database_url = _get_db_url(system_database_url=system_database_url)
    if not yes:
        confirm = click.confirm(
            f"This command re-owns {' and '.join(sources)} in your CRAWLOS system "
            f"database as '{new_name}'. Stop the application being renamed before "
            "running this. Are you sure you want to proceed?"
        )
        if not confirm:
            click.echo("Operation cancelled.")
            raise click.exceptions.Exit()
    client = CRAWLOSClient(
        system_database_url=system_database_url, crawlos_system_schema=schema
    )
    try:
        moved = client.rename_application(
            old_name,
            new_name,
            batch_size=batch_size,
            adopt_unclaimed_rows=adopt_unclaimed_rows,
        )
        print(json.dumps(moved, indent=2))
    except click.exceptions.Exit:
        raise
    except Exception as e:
        click.echo(f"Error renaming application: {str(e)}", err=True)
        raise click.exceptions.Exit(code=1)


@workflow.command(name="list", help="List workflows for your application")
@click.option(
    "--sys-db-url", "-s", "system_database_url", help="Your CRAWLOS system database URL"
)
@click.option("--limit", "-l", type=int, default=10, help="Limit the results returned")
@click.option("--user", "-u", help="Retrieve workflows run by this user")
@click.option(
    "--start-time",
    "-t",
    help="Retrieve workflows starting after this timestamp (ISO 8601 format)",
)
@click.option(
    "--end-time",
    "-e",
    help="Retrieve workflows starting before this timestamp (ISO 8601 format)",
)
@click.option(
    "--status",
    "-S",
    help="Retrieve workflows with this status (PENDING, SUCCESS, ERROR, ENQUEUED, DELAYED, SUSPENDED, CANCELLED, or MAX_RECOVERY_ATTEMPTS_EXCEEDED)",
)
@click.option(
    "--application-version",
    "-v",
    help="Retrieve workflows with this application version",
)
@click.option("--name", "-n", help="Retrieve workflows with this name")
@click.option(
    "--application-name",
    "-a",
    help="Retrieve workflows owned by this application",
)
@click.option(
    "--sort-desc",
    "-d",
    is_flag=True,
    help="Sort the results in descending order (older first)",
)
@click.option("--offset", "-o", type=int, help="Offset for pagination")
@click.option(
    "--schema",
    default="crawlos",
    help='Schema name for CRAWLOS system tables. Defaults to "crawlos".',
)
def list_workflows(
    system_database_url: Optional[str],
    limit: int,
    user: Optional[str],
    start_time: Optional[str],
    end_time: Optional[str],
    status: Optional[str],
    application_version: Optional[str],
    name: Optional[str],
    application_name: Optional[str],
    sort_desc: bool,
    offset: Optional[int],
    schema: Optional[str],
) -> None:
    system_database_url = _get_db_url(system_database_url=system_database_url)
    client = CRAWLOSClient(
        system_database_url=system_database_url,
        crawlos_system_schema=schema,
    )
    workflows = client.list_workflows(
        limit=limit,
        offset=offset,
        sort_desc=sort_desc,
        user=user,
        start_time=start_time,
        end_time=end_time,
        status=status,
        app_version=application_version,
        name=name,
        application_name=application_name,
    )
    print(json.dumps([w.__dict__ for w in workflows], cls=DefaultEncoder))


@workflow.command(help="Retrieve the status of a workflow")
@click.argument("workflow_id")
@click.option(
    "--sys-db-url", "-s", "system_database_url", help="Your CRAWLOS system database URL"
)
@click.option(
    "--schema",
    default="crawlos",
    help='Schema name for CRAWLOS system tables. Defaults to "crawlos".',
)
def get(
    workflow_id: str,
    system_database_url: Optional[str],
    schema: Optional[str],
) -> None:
    system_database_url = _get_db_url(system_database_url=system_database_url)
    client = CRAWLOSClient(
        system_database_url=system_database_url,
        crawlos_system_schema=schema,
    )
    status = client.retrieve_workflow(workflow_id=workflow_id).get_status()
    print(json.dumps(status.__dict__, cls=DefaultEncoder))


@workflow.command(help="List the steps of a workflow")
@click.argument("workflow_id")
@click.option(
    "--sys-db-url", "-s", "system_database_url", help="Your CRAWLOS system database URL"
)
@click.option(
    "--schema",
    default="crawlos",
    help='Schema name for CRAWLOS system tables. Defaults to "crawlos".',
)
def steps(
    workflow_id: str,
    system_database_url: Optional[str],
    schema: Optional[str],
) -> None:
    system_database_url = _get_db_url(system_database_url=system_database_url)
    client = CRAWLOSClient(
        system_database_url=system_database_url,
        crawlos_system_schema=schema,
    )
    steps = client.list_workflow_steps(workflow_id=workflow_id)
    print(json.dumps(steps, cls=DefaultEncoder))


@workflow.command(
    help="Cancel a workflow so it is no longer automatically retried or restarted"
)
@click.argument("workflow_id")
@click.option(
    "--sys-db-url", "-s", "system_database_url", help="Your CRAWLOS system database URL"
)
@click.option(
    "--schema",
    default="crawlos",
    help='Schema name for CRAWLOS system tables. Defaults to "crawlos".',
)
def cancel(
    workflow_id: str,
    system_database_url: Optional[str],
    schema: Optional[str],
) -> None:
    system_database_url = _get_db_url(system_database_url=system_database_url)
    client = CRAWLOSClient(
        system_database_url=system_database_url,
        crawlos_system_schema=schema,
    )
    client.cancel_workflow(workflow_id=workflow_id)


@workflow.command(help="Resume a workflow that has been cancelled")
@click.argument("workflow_id")
@click.option(
    "--sys-db-url", "-s", "system_database_url", help="Your CRAWLOS system database URL"
)
@click.option(
    "--schema",
    default="crawlos",
    help='Schema name for CRAWLOS system tables. Defaults to "crawlos".',
)
def resume(
    workflow_id: str,
    system_database_url: Optional[str],
    schema: Optional[str],
) -> None:
    system_database_url = _get_db_url(system_database_url=system_database_url)
    client = CRAWLOSClient(
        system_database_url=system_database_url,
        crawlos_system_schema=schema,
    )
    client.resume_workflow(workflow_id=workflow_id)


def _parse_fork_input(raw: Optional[str]) -> Any:
    if raw is None:
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError as exc:
        raise click.BadParameter(f"invalid JSON: {exc}", param_hint="--input")


@workflow.command(
    help="fork a workflow from the beginning with a new id and from a step"
)
@click.argument("workflow_id")
@click.option("--step", "-S", type=int, default=1, help="Restart from this step")
@click.option("--forked-workflow-id", "-f", help="Custom ID for the forked workflow")
@click.option(
    "--application-version",
    "-v",
    help="Custom application version for the forked workflow",
)
@click.option(
    "--input",
    "-i",
    "input_json",
    help=(
        "JSON input override for the forked run: "
        '{"args": [...], "kwargs": {...}}, a JSON list for positional args, '
        "or a JSON object for keyword args."
    ),
)
@click.option(
    "--sys-db-url", "-s", "system_database_url", help="Your CRAWLOS system database URL"
)
@click.option(
    "--schema",
    default="crawlos",
    help='Schema name for CRAWLOS system tables. Defaults to "crawlos".',
)
def fork(
    workflow_id: str,
    step: int,
    forked_workflow_id: Optional[str],
    application_version: Optional[str],
    input_json: Optional[str],
    system_database_url: Optional[str],
    schema: Optional[str],
) -> None:
    system_database_url = _get_db_url(system_database_url=system_database_url)
    client = CRAWLOSClient(
        system_database_url=system_database_url,
        crawlos_system_schema=schema,
    )
    fork_input = _parse_fork_input(input_json)

    if forked_workflow_id is not None:
        with SetWorkflowID(forked_workflow_id):
            status = client.fork_workflow(
                workflow_id=workflow_id,
                start_step=step,
                application_version=application_version,
                input=fork_input,
            ).get_status()
    else:
        status = client.fork_workflow(
            workflow_id=workflow_id,
            start_step=step,
            application_version=application_version,
            input=fork_input,
        ).get_status()
    print(json.dumps(status.__dict__, cls=DefaultEncoder))


def _parse_budget_value(raw: str) -> Any:
    try:
        return int(raw)
    except ValueError:
        try:
            return float(raw)
        except ValueError:
            raise click.BadParameter(f"{raw!r} is not a number")


@workflow.command(
    help="Show the durable budget for a workflow, or extend it with --extend"
)
@click.argument("workflow_id")
@click.option(
    "--extend",
    "extend",
    multiple=True,
    metavar="KEY=VALUE",
    help="Resume a budget-paused run with more room, e.g. --extend max_cost_usd=0.25. Repeatable.",
)
@click.option(
    "--approver",
    default=None,
    help="Who approved the extra budget (recorded with the resumed run).",
)
@click.option(
    "--note",
    default=None,
    help="Why the budget was extended (recorded with the resumed run).",
)
@click.option(
    "--sys-db-url", "-s", "system_database_url", help="Your CRAWLOS system database URL"
)
@click.option(
    "--schema",
    default="crawlos",
    help='Schema name for CRAWLOS system tables. Defaults to "crawlos".',
)
def budget(
    workflow_id: str,
    extend: typing.Tuple[str, ...],
    approver: Optional[str],
    note: Optional[str],
    system_database_url: Optional[str],
    schema: Optional[str],
) -> None:
    system_database_url = _get_db_url(system_database_url=system_database_url)
    client = CRAWLOSClient(
        system_database_url=system_database_url,
        crawlos_system_schema=schema,
    )
    try:
        if extend:
            add: typing.Dict[str, Any] = {}
            for item in extend:
                name, sep, raw = item.partition("=")
                if not sep or not name.strip():
                    raise click.BadParameter(
                        f"expected KEY=VALUE, got {item!r}", param_hint="--extend"
                    )
                add[name.strip()] = _parse_budget_value(raw.strip())
            client.extend_budget(workflow_id, add=add, approver=approver, note=note)
        print(json.dumps(client.get_budget(workflow_id), cls=DefaultEncoder))
    finally:
        client.destroy()


@workflow.command(help="List approval requests recorded for a workflow")
@click.argument("workflow_id")
@click.option(
    "--sys-db-url", "-s", "system_database_url", help="Your CRAWLOS system database URL"
)
@click.option(
    "--schema",
    default="crawlos",
    help='Schema name for CRAWLOS system tables. Defaults to "crawlos".',
)
def approvals(
    workflow_id: str,
    system_database_url: Optional[str],
    schema: Optional[str],
) -> None:
    system_database_url = _get_db_url(system_database_url=system_database_url)
    client = CRAWLOSClient(
        system_database_url=system_database_url,
        crawlos_system_schema=schema,
    )
    print(json.dumps(client.list_approvals(workflow_id), cls=DefaultEncoder))
    client.destroy()


@queue.command(name="list", help="List enqueued functions for your application")
@click.option(
    "--sys-db-url", "-s", "system_database_url", help="Your CRAWLOS system database URL"
)
@click.option("--limit", "-l", type=int, help="Limit the results returned")
@click.option(
    "--start-time",
    "-t",
    help="Retrieve functions starting after this timestamp (ISO 8601 format)",
)
@click.option(
    "--end-time",
    "-e",
    help="Retrieve functions starting before this timestamp (ISO 8601 format)",
)
@click.option(
    "--status",
    "-S",
    help="Retrieve functions with this status (PENDING, SUCCESS, ERROR, ENQUEUED, DELAYED, SUSPENDED, CANCELLED, or MAX_RECOVERY_ATTEMPTS_EXCEEDED)",
)
@click.option("--queue-name", "-q", help="Retrieve functions on this queue")
@click.option("--name", "-n", help="Retrieve functions on this queue")
@click.option(
    "--application-name",
    "-a",
    help="Retrieve functions owned by this application",
)
@click.option(
    "--sort-desc",
    "-d",
    is_flag=True,
    help="Sort the results in descending order (older first)",
)
@click.option("--offset", "-o", type=int, help="Offset for pagination")
@click.option(
    "--schema",
    default="crawlos",
    help='Schema name for CRAWLOS system tables. Defaults to "crawlos".',
)
def list_queue(
    system_database_url: Optional[str],
    limit: Optional[int],
    start_time: Optional[str],
    end_time: Optional[str],
    status: Optional[str],
    queue_name: Optional[str],
    name: Optional[str],
    application_name: Optional[str],
    sort_desc: bool,
    offset: Optional[int],
    schema: Optional[str],
) -> None:
    system_database_url = _get_db_url(system_database_url=system_database_url)
    client = CRAWLOSClient(
        system_database_url=system_database_url,
        crawlos_system_schema=schema,
    )
    workflows = client.list_queued_workflows(
        limit=limit,
        offset=offset,
        sort_desc=sort_desc,
        start_time=start_time,
        end_time=end_time,
        queue_name=queue_name,
        status=status,
        name=name,
        application_name=application_name,
    )
    print(json.dumps([w.__dict__ for w in workflows], cls=DefaultEncoder))


# Registered last so groups sort after plain commands in help, matching the previous layout
workflow.add_command(queue)
app.add_command(workflow)
app.add_command(postgres)


if __name__ == "__main__":
    app()
