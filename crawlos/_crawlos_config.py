import json
import os
import re
from importlib import resources
from typing import Any, Dict, List, Optional, TypedDict, cast

import yaml
from jsonschema import ValidationError, validate
from rich import print
from sqlalchemy import URL

from ._db_wizard import db_wizard, load_db_connection
from ._error import CRAWLOSInitializationError
from ._logger import config_logger, crawlos_logger, init_logger

CRAWLOS_CONFIG_PATH = "crawlos-config.yaml"


class RuntimeConfig(TypedDict, total=False):
    start: List[str]
    setup: Optional[List[str]]
    admin_port: Optional[int]


class DatabaseConfig(TypedDict, total=False):
    hostname: str
    port: int
    username: str
    password: str
    connectionTimeoutMillis: Optional[int]
    app_db_name: str
    sys_db_name: Optional[str]
    ssl: Optional[bool]
    ssl_ca: Optional[str]
    local_suffix: Optional[bool]
    app_db_client: Optional[str]
    migrate: Optional[List[str]]
    rollback: Optional[List[str]]


class OTLPExporterConfig(TypedDict, total=False):
    logsEndpoint: Optional[str]
    tracesEndpoint: Optional[str]


class LoggerConfig(TypedDict, total=False):
    logLevel: Optional[str]


class TelemetryConfig(TypedDict, total=False):
    logs: Optional[LoggerConfig]
    OTLPExporter: Optional[OTLPExporterConfig]


class ConfigFile(TypedDict, total=False):
    """
    Data structure containing the CRAWLOS Configuration.

    This configuration data is typically loaded from `crawlos-config.yaml`.
    See `https://docs.crawlos.dev/api-reference/configuration`_

    Attributes:
        name (str): Application name
        language (str): The app language (probably `python`)
        runtimeConfig (RuntimeConfig): Configuration for request serving
        database (DatabaseConfig): Configuration for the application and system databases
        telemetry (TelemetryConfig): Configuration for tracing / logging
        env (Dict[str,str]): Environment varialbes
        application (Dict[str, Any]): Application-specific configuration section

    """

    name: str
    language: str
    runtimeConfig: RuntimeConfig
    database: DatabaseConfig
    telemetry: Optional[TelemetryConfig]
    env: Dict[str, str]
    application: Dict[str, Any]


def _substitute_env_vars(content: str) -> str:
    regex = r"\$\{([^}]+)\}"  # Regex to match ${VAR_NAME} style placeholders

    def replace_func(match: re.Match[str]) -> str:
        var_name = match.group(1)
        value = os.environ.get(
            var_name, ""
        )  # If the env variable is not set, return an empty string
        if value == "":
            crawlos_logger.warning(
                f"Variable {var_name} would be substituted from the process environment into crawlos-config.yaml, but is not defined"
            )
        return value

    return re.sub(regex, replace_func, content)


def get_crawlos_database_url(config_file_path: str = CRAWLOS_CONFIG_PATH) -> str:
    """
    Retrieve application database URL from configuration `.yaml` file.

    Loads the CRAWLOS `ConfigFile` from the specified path (typically `crawlos-config.yaml`),
        and returns the database URL for the application database.

    Args:
        config_file_path (str): The path to the yaml configuration file.

    Returns:
        str: Database URL for the application database

    """
    crawlos_config = load_config(config_file_path)
    db_url = URL.create(
        "postgresql+psycopg",
        username=crawlos_config["database"]["username"],
        password=crawlos_config["database"]["password"],
        host=crawlos_config["database"]["hostname"],
        port=crawlos_config["database"]["port"],
        database=crawlos_config["database"]["app_db_name"],
    )
    return db_url.render_as_string(hide_password=False)


def load_config(
    config_file_path: str = CRAWLOS_CONFIG_PATH,
    *,
    use_db_wizard: bool = True,
    silent: bool = False,
) -> ConfigFile:
    """
    Load the CRAWLOS `ConfigFile` from the specified path (typically `crawlos-config.yaml`).

    The configuration is also validated against the configuration file schema.

    Args:
        config_file_path (str): The path to the yaml configuration file.

    Returns:
        ConfigFile: The loaded configuration

    """

    init_logger()

    with open(config_file_path, "r") as file:
        content = file.read()
        substituted_content = _substitute_env_vars(content)
        data = yaml.safe_load(substituted_content)

    # Load the JSON schema relative to the package root
    schema_file = resources.files("crawlos").joinpath("crawlos-config.schema.json")
    with schema_file.open("r") as f:
        schema = json.load(f)

    # Validate the data against the schema
    try:
        validate(instance=data, schema=schema)
    except ValidationError as e:
        raise CRAWLOSInitializationError(f"Validation error: {e}")

    if "database" not in data:
        data["database"] = {}

    if "name" not in data:
        raise CRAWLOSInitializationError(
            f"crawlos-config.yaml must specify an application name"
        )

    if "language" not in data:
        raise CRAWLOSInitializationError(
            f"crawlos-config.yaml must specify the application language is Python"
        )

    if data["language"] != "python":
        raise CRAWLOSInitializationError(
            f'crawlos-config.yaml specifies invalid language { data["language"] }'
        )

    if "runtimeConfig" not in data or "start" not in data["runtimeConfig"]:
        raise CRAWLOSInitializationError(f"crawlos-config.yaml must specify a start command")

    if not _is_valid_app_name(data["name"]):
        raise CRAWLOSInitializationError(
            f'Invalid app name {data["name"]}.  App names must be between 3 and 30 characters long and contain only lowercase letters, numbers, dashes, and underscores.'
        )

    if "app_db_name" not in data["database"]:
        data["database"]["app_db_name"] = _app_name_to_db_name(data["name"])

    # Load the DB connection file. Use its values for missing fields from crawlos-config.yaml. Use defaults otherwise.
    data = cast(ConfigFile, data)
    db_connection = load_db_connection()
    if not silent:
        if os.getenv("CRAWLOS_DBHOST"):
            print(
                "[bold blue]Loading database connection parameters from debug environment variables[/bold blue]"
            )
        elif data["database"].get("hostname"):
            print(
                "[bold blue]Loading database connection parameters from crawlos-config.yaml[/bold blue]"
            )
        elif db_connection.get("hostname"):
            print(
                "[bold blue]Loading database connection parameters from .crawlos/db_connection[/bold blue]"
            )
        else:
            print(
                "[bold blue]Using default database connection parameters (localhost)[/bold blue]"
            )

    crawlos_dbport: Optional[int] = None
    dbport_env = os.getenv("CRAWLOS_DBPORT")
    if dbport_env:
        try:
            crawlos_dbport = int(dbport_env)
        except ValueError:
            pass
    crawlos_dblocalsuffix: Optional[bool] = None
    dblocalsuffix_env = os.getenv("CRAWLOS_DBLOCALSUFFIX")
    if dblocalsuffix_env:
        try:
            crawlos_dblocalsuffix = dblocalsuffix_env.casefold() == "true".casefold()
        except ValueError:
            pass

    data["database"]["hostname"] = (
        os.getenv("CRAWLOS_DBHOST")
        or data["database"].get("hostname")
        or db_connection.get("hostname")
        or "localhost"
    )

    data["database"]["port"] = (
        crawlos_dbport or data["database"].get("port") or db_connection.get("port") or 5432
    )
    data["database"]["username"] = (
        os.getenv("CRAWLOS_DBUSER")
        or data["database"].get("username")
        or db_connection.get("username")
        or "postgres"
    )
    data["database"]["password"] = (
        os.getenv("CRAWLOS_DBPASSWORD")
        or data["database"].get("password")
        or db_connection.get("password")
        or os.environ.get("PGPASSWORD")
        or "crawlos"
    )

    local_suffix = False
    dbcon_local_suffix = db_connection.get("local_suffix")
    if dbcon_local_suffix is not None:
        local_suffix = dbcon_local_suffix
    if data["database"].get("local_suffix") is not None:
        local_suffix = data["database"].get("local_suffix")
    if crawlos_dblocalsuffix is not None:
        local_suffix = crawlos_dblocalsuffix
    data["database"]["local_suffix"] = local_suffix

    # Configure the CRAWLOS logger
    config_logger(data)

    # Check the connectivity to the database and make sure it's properly configured
    # Note, never use db wizard if the CRAWLOS is running in debug mode (i.e. CRAWLOS_DEBUG_WORKFLOW_ID env var is set)
    debugWorkflowId = os.getenv("CRAWLOS_DEBUG_WORKFLOW_ID")
    if use_db_wizard and debugWorkflowId is None:
        data = db_wizard(data, config_file_path)

    if "local_suffix" in data["database"] and data["database"]["local_suffix"]:
        data["database"]["app_db_name"] = f"{data['database']['app_db_name']}_local"

    # Return data as ConfigFile type
    return data  # type: ignore


def _is_valid_app_name(name: str) -> bool:
    name_len = len(name)
    if name_len < 3 or name_len > 30:
        return False
    match = re.match("^[a-z0-9-_]+$", name)
    return True if match != None else False


def _app_name_to_db_name(app_name: str) -> str:
    name = app_name.replace("-", "_")
    return name if not name[0].isdigit() else f"_{name}"


def set_env_vars(config: ConfigFile) -> None:
    for env, value in config.get("env", {}).items():
        if value is not None:
            os.environ[env] = str(value)
