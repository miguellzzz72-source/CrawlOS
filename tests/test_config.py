# type: ignore

import os
from unittest.mock import mock_open
from urllib.parse import quote

import pytest
from sqlalchemy import NullPool, event
from sqlalchemy.exc import OperationalError

# Public API
from crawlos import CRAWLOS
from crawlos._crawlos_config import (
    ConfigFile,
    CRAWLOSConfig,
    configure_db_engine_parameters,
    load_config,
    overwrite_config,
    process_config,
    translate_crawlos_config_to_config_file,
)
from crawlos._error import CRAWLOSException, CRAWLOSInitializationError
from crawlos._serialization import DefaultSerializer
from crawlos._sys_db import SystemDatabase
from crawlos._utils import GlobalParams

mock_filename = "crawlos-config.yaml"
original_open = __builtins__["open"]


def generate_mock_open(filenames, mock_files):
    if not isinstance(filenames, list):
        filenames = [filenames]
    if not isinstance(mock_files, list):
        mock_files = [mock_files]

    def conditional_mock_open(*args, **kwargs):
        for filename, mock_file in zip(filenames, mock_files):
            if args[0] == filename:
                m = mock_open(read_data=mock_file)
                return m()
        return original_open(*args, **kwargs)

    return conditional_mock_open


"""
Test all the possible ways to configure CRAWLOS.
- First test the "switches" in the CRAWLOS.__init__() method, ensuring they find the config from the right place
- Then test each of the individual functions that process the config (load_config, overwrite_config, translate_crawlos_config_to_config_file, process_config)
"""


####################
# CRAWLOS launch
####################
def test_no_config_provided():
    with pytest.raises(TypeError) as exc_info:
        CRAWLOS()
    assert "missing 1 required keyword-only argument: 'config'" in str(exc_info.value)


def test_crawlosconfig_type_provided():
    config: CRAWLOSConfig = {
        "name": "some-app",
        "database_url": f"postgres://postgres:{os.environ.get('PGPASSWORD', 'crawlos')}@localhost:5432/some_app",
    }
    crawlos = CRAWLOS(config=config)
    assert crawlos._config["name"] == "some-app"
    assert crawlos._config["database_url"] == config["database_url"]
    crawlos.destroy()


####################
# LOAD CONFIG
####################


def test_load_valid_config_file(mocker):
    mock_config = """
        name: "some-app"
        runtimeConfig:
            start:
                - "python3 main.py"
            admin_port: 8001
        database_url: "postgres://user:crawlos@localhost:5432/dbname?connect_timeout=10&sslmode=require&sslrootcert=ca.pem"
        system_database_url: "postgres://user:crawlos@localhost:5432/dbname_crawlos_sys?connect_timeout=10&sslmode=require&sslrootcert=ca.pem"
        telemetry:
            OTLPExporter:
                logsEndpoint: 'fooLogs'
                tracesEndpoint: 'fooTraces'
    """
    mocker.patch(
        "builtins.open", side_effect=generate_mock_open(mock_filename, mock_config)
    )

    configFile = load_config(mock_filename)
    assert configFile["name"] == "some-app"
    assert (
        configFile["database_url"]
        == f"postgres://user:crawlos@localhost:5432/dbname?connect_timeout=10&sslmode=require&sslrootcert=ca.pem"
    )
    assert (
        configFile["system_database_url"]
        == f"postgres://user:crawlos@localhost:5432/dbname_crawlos_sys?connect_timeout=10&sslmode=require&sslrootcert=ca.pem"
    )

    assert configFile["telemetry"]["OTLPExporter"]["logsEndpoint"] == ["fooLogs"]
    assert configFile["telemetry"]["OTLPExporter"]["tracesEndpoint"] == ["fooTraces"]


def test_load_config_with_unset_database_url_env_var(mocker):
    mock_config = """
    name: "some-app"
    database_url: ${UNSET}
    """

    mocker.patch(
        "builtins.open", side_effect=generate_mock_open(mock_filename, mock_config)
    )

    configFile = load_config(mock_filename)
    assert configFile["name"] == "some-app"


def test_load_config_file_open_error(mocker):
    """Test handling when the config file can't be opened."""
    mocker.patch("builtins.open", side_effect=FileNotFoundError("File not found"))

    with pytest.raises(FileNotFoundError):
        load_config()


def test_load_config_file_not_a_dict(mocker):
    """Test handling when YAML doesn't parse to a dictionary."""
    mock_config = "just a string"
    mocker.patch(
        "builtins.open", side_effect=generate_mock_open("crawlos-config.yaml", mock_config)
    )

    with pytest.raises(CRAWLOSInitializationError) as exc_info:
        load_config()

    assert "must contain a dictionary" in str(exc_info.value)


def test_load_config_file_custom_path():
    """Test parsing a config file from a custom path."""
    mock_config = """
    name: "test-app"
    """
    custom_path = "/custom/path/crawlos-config.yaml"
    from unittest.mock import mock_open, patch

    with patch("builtins.open", mock_open(read_data=mock_config)) as mock_file:
        result = load_config(custom_path)
        mock_file.assert_called_with(custom_path, "r")
        assert result["name"] == "test-app"


####################
# PROCESS CONFIG
####################


# Full config provided
def test_process_config_full():
    config: ConfigFile = {
        "name": "some-app",
        "database_url": "postgres://user:password@localhost:7777/dbn?connect_timeout=1&sslmode=require&sslrootcert=ca.pem",
        "database": {
            "sys_db_pool_size": 27,
            "db_engine_kwargs": {"key": "value"},
            "migrate": ["alembic upgrade head"],
        },
        "runtimeConfig": {
            "start": ["python3 main.py"],
            "admin_port": 8001,
            "run_admin_server": False,
            "setup": ["echo 'hello'"],
        },
        "telemetry": {
            "logs": {
                "logLevel": "DEBUG",
            },
            "OTLPExporter": {
                "logsEndpoint": ["thelogsendpoint"],
                "tracesEndpoint": ["thetracesendpoint"],
            },
        },
        "env": {
            "FOO": "BAR",
        },
    }

    configFile = process_config(data=config)
    assert configFile["name"] == "some-app"
    assert (
        configFile["database_url"]
        == "postgres://user:password@localhost:7777/dbn?connect_timeout=1&sslmode=require&sslrootcert=ca.pem"
    )
    assert (
        configFile["system_database_url"]
        == f"postgres://user:password@localhost:7777/dbn_crawlos_sys?connect_timeout=1&sslmode=require&sslrootcert=ca.pem"
    )
    assert configFile["database"]["migrate"] == ["alembic upgrade head"]
    assert configFile["database"]["db_engine_kwargs"] == {
        "key": "value",
        "pool_timeout": 30,
        "max_overflow": 0,
        "pool_size": 20,
        "pool_pre_ping": True,
        "connect_args": {"connect_timeout": 1, "application_name": "crawlos"},
    }
    assert configFile["database"]["sys_db_engine_kwargs"] == {
        "key": "value",
        "pool_timeout": 30,
        "max_overflow": 0,
        "pool_size": 27,
        "pool_pre_ping": True,
        "connect_args": {"connect_timeout": 1, "application_name": "crawlos"},
    }
    assert configFile["runtimeConfig"]["start"] == ["python3 main.py"]
    assert configFile["runtimeConfig"]["admin_port"] == 8001
    assert configFile["runtimeConfig"]["run_admin_server"] == False
    assert configFile["runtimeConfig"]["setup"] == ["echo 'hello'"]
    assert configFile["telemetry"]["logs"]["logLevel"] == "DEBUG"
    assert configFile["telemetry"]["OTLPExporter"]["logsEndpoint"] == [
        "thelogsendpoint"
    ]
    assert configFile["telemetry"]["OTLPExporter"]["tracesEndpoint"] == [
        "thetracesendpoint"
    ]
    assert configFile["env"]["FOO"] == "BAR"


def test_process_config_system_database():
    config: ConfigFile = {
        "name": "some-app",
        "database_url": "postgres://user:password@localhost:7777/dbn?connect_timeout=1&sslmode=require&sslrootcert=ca.pem",
        "system_database_url": "postgres://user:password@localhost:7778/dbn_sys?connect_timeout=1&sslmode=require&sslrootcert=ca.pem",
        "database": {
            "sys_db_pool_size": 27,
            "db_engine_kwargs": {"key": "value"},
            "migrate": ["alembic upgrade head"],
        },
    }

    configFile = process_config(data=config)
    assert configFile["name"] == "some-app"
    assert configFile["database_url"] == config["database_url"]
    assert configFile["system_database_url"] == config["system_database_url"]
    assert configFile["database"]["db_engine_kwargs"] == {
        "key": "value",
        "pool_timeout": 30,
        "max_overflow": 0,
        "pool_size": 20,
        "pool_pre_ping": True,
        "connect_args": {"connect_timeout": 1, "application_name": "crawlos"},
    }
    assert configFile["database"]["sys_db_engine_kwargs"] == {
        "key": "value",
        "pool_timeout": 30,
        "max_overflow": 0,
        "pool_size": 27,
        "pool_pre_ping": True,
        "connect_args": {"connect_timeout": 1, "application_name": "crawlos"},
    }


def test_process_config_only_system_database():
    config: ConfigFile = {
        "name": "some-app",
        "system_database_url": "postgres://user:password@localhost:7778/dbn_sys?connect_timeout=1&sslmode=require&sslrootcert=ca.pem",
    }

    configFile = process_config(data=config)
    assert configFile["name"] == "some-app"
    assert configFile["system_database_url"] == config["system_database_url"]
    assert configFile["database_url"] is None


def test_process_config_sqlite():
    config: ConfigFile = {
        "name": "some-app",
        "database_url": "sqlite:///test.sqlite",
        "system_database_url": "sqlite:///test.sys.sqlite",
    }

    configFile = process_config(data=config)
    assert configFile["name"] == "some-app"
    assert configFile["database_url"] == config["database_url"]
    assert configFile["system_database_url"] == config["system_database_url"]


def test_process_config_load_defaults():
    config: ConfigFile = {
        "name": "some-app",
    }
    processed_config = process_config(data=config)
    assert processed_config["name"] == "some-app"
    assert processed_config["database_url"] is None
    assert processed_config["system_database_url"] == f"sqlite:///some_app.sqlite"
    assert processed_config["database"]["db_engine_kwargs"] is not None
    assert processed_config["database"]["sys_db_engine_kwargs"] is not None
    assert processed_config["telemetry"]["logs"]["logLevel"] == "INFO"
    assert processed_config["runtimeConfig"]["run_admin_server"] == False


def test_process_config_load_default_with_None_database_url():
    config: ConfigFile = {
        "name": "some-app",
        "database_url": None,
    }
    processed_config = process_config(data=config)
    assert processed_config["name"] == "some-app"
    assert processed_config["database_url"] is None
    assert processed_config["system_database_url"] == f"sqlite:///some_app.sqlite"
    assert processed_config["database"]["db_engine_kwargs"] is not None
    assert processed_config["database"]["sys_db_engine_kwargs"] is not None
    assert processed_config["telemetry"]["logs"]["logLevel"] == "INFO"
    assert processed_config["runtimeConfig"]["run_admin_server"] == False


def test_process_config_load_default_with_empty_database_url():
    config: ConfigFile = {
        "name": "some-app",
        "database_url": "",
    }
    processed_config = process_config(data=config)
    assert processed_config["name"] == "some-app"
    assert processed_config["database_url"] is None
    assert processed_config["system_database_url"] == f"sqlite:///some_app.sqlite"
    assert processed_config["database"]["db_engine_kwargs"] is not None
    assert processed_config["database"]["sys_db_engine_kwargs"] is not None
    assert processed_config["telemetry"]["logs"]["logLevel"] == "INFO"
    assert processed_config["runtimeConfig"]["run_admin_server"] == False


def test_config_missing_name():
    config = {}
    with pytest.raises(CRAWLOSInitializationError) as exc_info:
        process_config(data=config)

    assert "must specify an application name" in str(exc_info.value)


def test_config_bad_name():
    config: ConfigFile = {
        "name": "some app",
    }
    with pytest.raises(CRAWLOSInitializationError) as exc_info:
        process_config(data=config)
    assert "Invalid app name" in str(exc_info.value)


def test_config_name_length_bounds():
    for name in ["abc", "a" * 256]:
        config: ConfigFile = {"name": name}
        assert process_config(data=config)["name"] == name

    for name in ["ab", "a" * 257]:
        config = {"name": name}
        with pytest.raises(CRAWLOSInitializationError) as exc_info:
            process_config(data=config)
        assert "Invalid app name" in str(exc_info.value)


####################
# PROCESS DB ENGINE KWARGS
####################
def test_configure_db_engine_parameters_defaults():
    """Test that default values are set when no pool sizes or kwargs are provided."""
    data: DatabaseConfig = {}

    configure_db_engine_parameters(data)

    assert data["db_engine_kwargs"] == {
        "pool_timeout": 30,
        "max_overflow": 0,
        "pool_size": 20,
        "pool_pre_ping": True,
        "connect_args": {"connect_timeout": 10, "application_name": "crawlos"},
    }
    assert data["sys_db_engine_kwargs"] == {
        "pool_timeout": 30,
        "max_overflow": 0,
        "pool_size": 20,
        "pool_pre_ping": True,
        "connect_args": {"connect_timeout": 10, "application_name": "crawlos"},
    }


def test_configure_db_engine_parameters_custom_sys_db_pool_sizes():
    """Test that custom pool sizes are preserved and used in engine kwargs."""
    data: DatabaseConfig = {"sys_db_pool_size": 35}

    configure_db_engine_parameters(data)

    assert data["db_engine_kwargs"] == {
        "pool_timeout": 30,
        "max_overflow": 0,
        "pool_size": 20,
        "pool_pre_ping": True,
        "connect_args": {"connect_timeout": 10, "application_name": "crawlos"},
    }
    assert data["sys_db_engine_kwargs"] == {
        "pool_timeout": 30,
        "max_overflow": 0,
        "pool_size": 35,
        "pool_pre_ping": True,
        "connect_args": {"connect_timeout": 10, "application_name": "crawlos"},
    }


def test_configure_db_engine_parameters_user_kwargs_override():
    """Test that user-provided db_engine_kwargs override defaults."""
    data: DatabaseConfig = {
        "sys_db_pool_size": 35,
        "db_engine_kwargs": {
            "pool_timeout": 60,
            "max_overflow": 10,
            "pool_pre_ping": True,
            "custom_param": "value",
            "pool_size": 50,
            "connect_args": {
                "connect_timeout": 30,
                "key": "value",
                "application_name": "crawlos",
            },
        },
    }

    configure_db_engine_parameters(data)

    # User kwargs should override defaults and include custom params
    assert data["db_engine_kwargs"] == {
        "pool_timeout": 60,
        "max_overflow": 10,
        "pool_pre_ping": True,
        "custom_param": "value",
        "pool_size": 50,
        "connect_args": {
            "connect_timeout": 30,
            "key": "value",
            "application_name": "crawlos",
        },
    }

    # System engine kwargs should use system pool size but same user overrides
    assert data["sys_db_engine_kwargs"] == {
        "pool_timeout": 60,
        "max_overflow": 10,
        "pool_pre_ping": True,
        "custom_param": "value",
        "pool_size": 35,
        "connect_args": {
            "connect_timeout": 30,
            "key": "value",
            "application_name": "crawlos",
        },
    }


def test_configure_db_engine_parameters_user_kwargs_and_db_url_connect_timeout():
    """Test that user-provided db_engine_kwargs override defaults and include connect_timeout from db_url."""
    data: DatabaseConfig = {
        "db_engine_kwargs": {
            "pool_timeout": 60,
            "pool_pre_ping": True,
            "custom_param": "value",
            "pool_size": 50,
        },
    }

    configure_db_engine_parameters(data, connect_timeout=22)

    # User kwargs should override defaults and include custom params
    assert data["db_engine_kwargs"] == {
        "pool_timeout": 60,
        "max_overflow": 0,
        "pool_pre_ping": True,
        "custom_param": "value",
        "pool_size": 50,
        "connect_args": {"connect_timeout": 22, "application_name": "crawlos"},
    }

    # System engine kwargs should use system pool size but same user overrides
    assert data["sys_db_engine_kwargs"] == {
        "pool_timeout": 60,
        "max_overflow": 0,
        "pool_pre_ping": True,
        "custom_param": "value",
        "pool_size": 50,
        "connect_args": {"connect_timeout": 22, "application_name": "crawlos"},
    }


def test_configure_db_engine_parameters_user_kwargs_plus_db_url_connect_timeout():
    """Test that user-provided db_engine_kwargs override defaults and connect_timeout from db_url."""
    data: DatabaseConfig = {
        "db_engine_kwargs": {
            "pool_timeout": 60,
            "pool_pre_ping": True,
            "custom_param": "value",
            "pool_size": 50,
            "connect_args": {"connect_timeout": 1},
        },
    }

    configure_db_engine_parameters(data, connect_timeout=22)

    # User kwargs should override defaults and include custom params
    assert data["db_engine_kwargs"] == {
        "pool_timeout": 60,
        "max_overflow": 0,
        "pool_pre_ping": True,
        "custom_param": "value",
        "pool_size": 50,
        "connect_args": {"connect_timeout": 1},
    }

    # System engine kwargs should use system pool size but same user overrides
    assert data["sys_db_engine_kwargs"] == {
        "pool_timeout": 60,
        "max_overflow": 0,
        "pool_pre_ping": True,
        "custom_param": "value",
        "pool_size": 50,
        "connect_args": {"connect_timeout": 1},
    }


def test_configure_db_engine_parameters_user_kwargs_mixed_params():
    """Test that user-provided db_engine_kwargs override defaults."""
    data: DatabaseConfig = {
        "db_engine_kwargs": {
            "pool_timeout": 60,
            "pool_pre_ping": True,
            "custom_param": "value",
            "pool_size": 50,
        }
    }

    configure_db_engine_parameters(data)

    # User kwargs should override defaults and include custom params
    assert data["db_engine_kwargs"] == {
        "pool_timeout": 60,
        "max_overflow": 0,
        "pool_pre_ping": True,
        "custom_param": "value",
        "pool_size": 50,
        "connect_args": {"connect_timeout": 10, "application_name": "crawlos"},
    }

    # System engine kwargs should use system pool size but same user overrides
    assert data["sys_db_engine_kwargs"] == {
        "pool_timeout": 60,
        "max_overflow": 0,
        "pool_pre_ping": True,
        "custom_param": "value",
        "pool_size": 50,
        "connect_args": {"connect_timeout": 10, "application_name": "crawlos"},
    }


def test_configure_db_engine_parameters_empty_user_kwargs():
    """Test handling of empty user kwargs dict."""
    data: DatabaseConfig = {"db_engine_kwargs": {}}

    configure_db_engine_parameters(data)

    assert data["db_engine_kwargs"] == {
        "pool_timeout": 30,
        "max_overflow": 0,
        "pool_size": 20,
        "pool_pre_ping": True,
        "connect_args": {"connect_timeout": 10, "application_name": "crawlos"},
    }
    assert data["sys_db_engine_kwargs"] == {
        "pool_timeout": 30,
        "max_overflow": 0,
        "pool_size": 20,
        "pool_pre_ping": True,
        "connect_args": {"connect_timeout": 10, "application_name": "crawlos"},
    }


####################
# VALIDATE DATABASE URL
####################


def test_process_config_with_wrong_db_url():
    # Missing dbname
    config: ConfigFile = {
        "name": "some-app",
        "database_url": "postgres://user:password@h:1234",
    }
    with pytest.raises(CRAWLOSInitializationError) as exc_info:
        process_config(data=config)
    assert "Database name must be specified in the connection URL" in str(
        exc_info.value
    )

    # Missing dbname in system database
    config: ConfigFile = {
        "name": "some-app",
        "system_database_url": "postgres://user:password@h:1234",
    }
    with pytest.raises(CRAWLOSInitializationError) as exc_info:
        process_config(data=config)
    assert "Database name must be specified in the connection URL" in str(
        exc_info.value
    )


def test_database_url_no_password(skip_with_sqlite: None):
    """Test that the database URL can be provided without a password."""
    expected_url = "postgresql://postgres@localhost:5432/crawlostestpy?sslmode=disable"
    config: CRAWLOSConfig = {
        "name": "some-app",
        "database_url": expected_url,
    }
    processed_config = translate_crawlos_config_to_config_file(config)
    assert processed_config["name"] == "some-app"
    assert processed_config["database_url"] == expected_url


####################
# TRANSLATE CRAWLOSConfig to ConfigFile
####################


def test_translate_crawlosconfig_full_input():
    # Give all fields
    config: CRAWLOSConfig = {
        "name": "test-app",
        "database_url": "postgres://user:password@localhost:5432/dbname?connect_timeout=11&sslmode=require&sslrootcert=ca.pem",
        "sys_db_pool_size": 27,
        "db_engine_kwargs": {"key": "value"},
        "log_level": "DEBUG",
        "otlp_traces_endpoints": ["http://otel:7777", "notused"],
        "admin_port": 8001,
        "run_admin_server": False,
        "crawlos_system_schema": "foobar",
    }

    translated_config = translate_crawlos_config_to_config_file(config)

    assert translated_config["name"] == "test-app"
    assert translated_config["database_url"] == config["database_url"]
    assert translated_config["database"]["sys_db_pool_size"] == 27
    assert translated_config["database"]["db_engine_kwargs"] == {"key": "value"}
    assert translated_config["telemetry"]["logs"]["logLevel"] == "DEBUG"
    assert translated_config["telemetry"]["OTLPExporter"]["tracesEndpoint"] == [
        "http://otel:7777",
        "notused",
    ]
    assert translated_config["telemetry"]["OTLPExporter"]["logsEndpoint"] == []
    assert translated_config["telemetry"]["disable_otlp"] == True
    assert translated_config["runtimeConfig"]["admin_port"] == 8001
    assert translated_config["runtimeConfig"]["run_admin_server"] == False
    assert translated_config["crawlos_system_schema"] == "foobar"
    assert translated_config["use_listen_notify"] == True
    assert translated_config["run_migrations"] == True
    assert "start" not in translated_config["runtimeConfig"]
    assert "setup" not in translated_config["runtimeConfig"]
    assert "env" not in translated_config


def test_translate_crawlosconfig_notification_coalesce_sec():
    # A valid value is threaded into runtimeConfig.
    ok: CRAWLOSConfig = {"name": "test-app", "notification_coalesce_sec": 0.001}
    translated = translate_crawlos_config_to_config_file(ok)
    assert translated["runtimeConfig"]["notification_coalesce_sec"] == 0.001

    # Invalid values are rejected, including NaN/inf which would otherwise crash run_notifier's time.sleep.
    for bad in [0.0005, 0.0, -1.0, float("nan"), float("inf")]:
        with pytest.raises(CRAWLOSInitializationError) as exc_info:
            translate_crawlos_config_to_config_file(
                {"name": "test-app", "notification_coalesce_sec": bad}
            )
        assert "notification_coalesce_sec" in str(exc_info.value)


def test_translate_crawlosconfig_observability_query_timeout_sec():
    # A valid value is threaded into runtimeConfig, including a non-positive one, which disables the cap.
    for ok_value in [5.0, 0]:
        ok: CRAWLOSConfig = {
            "name": "test-app",
            "observability_query_timeout_sec": ok_value,
        }
        translated = translate_crawlos_config_to_config_file(ok)
        assert (
            translated["runtimeConfig"]["observability_query_timeout_sec"] == ok_value
        )

    # NaN/inf are rejected: the timeout becomes an integer number of milliseconds.
    for bad in [float("nan"), float("inf")]:
        with pytest.raises(CRAWLOSInitializationError) as exc_info:
            translate_crawlos_config_to_config_file(
                {"name": "test-app", "observability_query_timeout_sec": bad}
            )
        assert "observability_query_timeout_sec" in str(exc_info.value)

        with pytest.raises(CRAWLOSInitializationError) as exc_info:
            SystemDatabase.create(
                system_database_url="sqlite:///crawlos.sqlite",
                engine_kwargs={},
                engine=None,
                schema=None,
                serializer=DefaultSerializer(),
                executor_id=None,
                observability_query_timeout_sec=bad,
            )
        assert "observability_query_timeout_sec" in str(exc_info.value)


def test_translate_crawlosconfig_run_migrations():
    # Defaults to True, and an explicit setting survives translation.
    assert (
        translate_crawlos_config_to_config_file({"name": "test-app"})["run_migrations"]
        == True
    )
    disabled: CRAWLOSConfig = {"name": "test-app", "run_migrations": False}
    assert translate_crawlos_config_to_config_file(disabled)["run_migrations"] == False


def test_translate_crawlosconfig_kafka_queue_polling_interval_sec():
    # A valid value is threaded into runtimeConfig.
    ok: CRAWLOSConfig = {"name": "test-app", "kafka_queue_polling_interval_sec": 5.0}
    translated = translate_crawlos_config_to_config_file(ok)
    assert translated["runtimeConfig"]["kafka_queue_polling_interval_sec"] == 5.0

    # Invalid values are rejected, including NaN/inf which would otherwise crash the queue worker's wait.
    for bad in [0.0005, 0.0, -1.0, float("nan"), float("inf")]:
        with pytest.raises(CRAWLOSInitializationError) as exc_info:
            translate_crawlos_config_to_config_file(
                {"name": "test-app", "kafka_queue_polling_interval_sec": bad}
            )
        assert "kafka_queue_polling_interval_sec" in str(exc_info.value)


def test_translate_crawlosconfig_minimal_input():
    config: CRAWLOSConfig = {
        "name": "test-app",
    }
    translated_config = translate_crawlos_config_to_config_file(config)

    assert translated_config["name"] == "test-app"
    assert translated_config["telemetry"]["logs"]["logLevel"] == "INFO"
    assert translated_config["runtimeConfig"]["run_admin_server"] == False
    assert "admin_port" not in translated_config["runtimeConfig"]
    assert "database" not in translated_config
    assert "env" not in translated_config


def test_translate_crawlosconfig_just_sys_db_pool_size():
    config: CRAWLOSConfig = {
        "name": "test-app",
        "sys_db_pool_size": 27,
    }
    translated_config = translate_crawlos_config_to_config_file(config)

    assert translated_config["database"]["sys_db_pool_size"] == 27
    assert "env" not in translated_config


def test_translate_crawlosconfig_sys_db_polling_concurrency():
    config: CRAWLOSConfig = {
        "name": "test-app",
        "sys_db_pool_size": 50,
        "sys_db_polling_concurrency": 8,
    }
    translated_config = translate_crawlos_config_to_config_file(config)

    assert translated_config["database"]["sys_db_pool_size"] == 50
    assert translated_config["database"]["sys_db_polling_concurrency"] == 8

    # When unset, translation leaves it absent; the default is materialized later in SystemDatabase.
    translated_config = translate_crawlos_config_to_config_file(
        {
            "name": "test-app",
            "sys_db_pool_size": 50,
        }
    )
    assert translated_config["database"]["sys_db_pool_size"] == 50
    assert "sys_db_polling_concurrency" not in translated_config["database"]


def test_translate_crawlosconfig_just_db_engine_kwargs():
    config: CRAWLOSConfig = {
        "name": "test-app",
        "db_engine_kwargs": {"key": "value"},
    }
    translated_config = translate_crawlos_config_to_config_file(config)

    assert translated_config["database"]["db_engine_kwargs"] == {"key": "value"}
    assert "sys_db_pool_size" not in translated_config["database"]
    assert "env" not in translated_config
    assert "admin_port" not in translated_config["runtimeConfig"]


def test_translate_crawlosconfig_just_admin_port():
    config: CRAWLOSConfig = {
        "name": "test-app",
        "admin_port": 8001,
    }
    translated_config = translate_crawlos_config_to_config_file(config)

    # Setting a port does not enable the deprecated admin server; run_admin_server must be set explicitly.
    assert translated_config["runtimeConfig"]["admin_port"] == 8001
    assert translated_config["runtimeConfig"]["run_admin_server"] == False
    assert "env" not in translated_config
    assert "database" not in translated_config


def test_translate_crawlosconfig_just_run_admin_server():
    config: CRAWLOSConfig = {
        "name": "test-app",
        "run_admin_server": True,
    }
    translated_config = translate_crawlos_config_to_config_file(config)

    assert translated_config["name"] == "test-app"
    assert translated_config["telemetry"]["logs"]["logLevel"] == "INFO"
    assert translated_config["runtimeConfig"]["run_admin_server"] == True
    assert "admin_port" not in translated_config["runtimeConfig"]
    assert "env" not in translated_config
    assert "database" not in translated_config


def test_admin_server_defaults_on_in_crawlos_cloud():
    # The deprecated admin server is off by default everywhere except CRAWLOS Cloud, which depends on it.
    original = GlobalParams.crawlos_cloud
    GlobalParams.crawlos_cloud = True
    try:
        translated_config = translate_crawlos_config_to_config_file({"name": "test-app"})
        assert translated_config["runtimeConfig"]["run_admin_server"] == True
        # overwrite_config strips run_admin_server in CRAWLOS Cloud, so process_config must default it back on.
        processed_config = process_config(data={"name": "test-app"})
        assert processed_config["runtimeConfig"]["run_admin_server"] == True
    finally:
        GlobalParams.crawlos_cloud = original


def test_translate_empty_otlp_traces_endpoints():
    # Give an empty OTLP traces endpoint list
    config: CRAWLOSConfig = {
        "name": "test-app",
        "otlp_traces_endpoints": [],
    }
    translated_config = translate_crawlos_config_to_config_file(config)
    assert len(translated_config["telemetry"]["OTLPExporter"]["logsEndpoint"]) == 0
    assert len(translated_config["telemetry"]["OTLPExporter"]["tracesEndpoint"]) == 0
    assert translated_config["telemetry"]["logs"]["logLevel"] == "INFO"


def test_translate_ignores_otlp_traces_not_list():
    # Give an empty OTLP traces endpoint list
    config: CRAWLOSConfig = {
        "name": "test-app",
        "otlp_traces_endpoints": "http://otel:7777",
    }
    translated_config = translate_crawlos_config_to_config_file(config)
    assert translated_config["name"] == "test-app"
    assert len(translated_config["telemetry"]["OTLPExporter"]["logsEndpoint"]) == 0
    assert len(translated_config["telemetry"]["OTLPExporter"]["tracesEndpoint"]) == 0


def test_translate_missing_name():
    with pytest.raises(CRAWLOSInitializationError) as exc_info:
        translate_crawlos_config_to_config_file({})
    assert (
        "Error initializing CRAWLOS: Configuration must specify an application name"
        in str(exc_info.value)
    )


def test_translate_application_database_url():
    config: CRAWLOSConfig = {
        "name": "test-app",
        "application_database_url": "postgres://user:password@localhost:5432/dbname?connect_timeout=11&sslmode=require&sslrootcert=ca.pem",
        "system_database_url": "postgres://user:password@localhost:5432/dbname_sys?connect_timeout=11&sslmode=require&sslrootcert=ca.pem",
    }
    translated_config = translate_crawlos_config_to_config_file(config)
    assert translated_config["name"] == "test-app"
    assert translated_config["database_url"] == config["application_database_url"]
    assert translated_config["system_database_url"] == config["system_database_url"]


####################
# CONFIG OVERWRITE
####################


def test_overwrite_config(mocker):
    # Setup a typical crawlos-config.yaml file
    mock_config = """
    name: "stock-prices"
    language: "python"
    database:
        migrate:
            - alembic upgrade head
    telemetry:
        logs:
            logLevel: INFO
        OTLPExporter:
            logsEndpoint: thelogsendpoint
            tracesEndpoint:  thetracesendpoint
    runtimeConfig:
        start:
            - "a start command"
    """
    mocker.patch(
        "builtins.open", side_effect=generate_mock_open("crawlos-config.yaml", mock_config)
    )

    provided_config: ConfigFile = {
        "name": "test-app",
        "database": {},
        "telemetry": {
            "OTLPExporter": {
                "tracesEndpoint": ["a"],
                "logsEndpoint": ["b"],
            },
            "logs": {
                "logLevel": "DEBUG",
            },
        },
        "runtimeConfig": {
            "admin_port": 8001,
            "run_admin_server": True,
        },
        "env": {
            "FOO": "BAR",
        },
    }
    exported_db_url = "postgres://crawlosadmin:pwd@hostname:1234/appdbname?connect_timeout=10000&sslmode=require&sslrootcert=cert.pem"
    os.environ["CRAWLOS_DATABASE_URL"] = exported_db_url
    exported_sys_db_url = "postgres://crawlosadmin:pwd@hostname:1234/appdbname_crawlos_sys?connect_timeout=10000&sslmode=require&sslrootcert=cert.pem"
    os.environ["CRAWLOS_SYSTEM_DATABASE_URL"] = exported_sys_db_url

    config = overwrite_config(provided_config)

    assert config["name"] == "stock-prices"
    assert config["database_url"] == exported_db_url
    assert config["system_database_url"] == exported_sys_db_url
    assert "sys_db_pool_size" not in config["database"]
    assert config["telemetry"]["logs"]["logLevel"] == "DEBUG"
    assert config["telemetry"]["OTLPExporter"]["tracesEndpoint"] == [
        "a",
        "thetracesendpoint",
    ]
    assert config["telemetry"]["OTLPExporter"]["logsEndpoint"] == [
        "b",
        "thelogsendpoint",
    ]
    assert config["telemetry"]["disable_otlp"] == False
    assert "admin_port" not in config["runtimeConfig"]
    assert "run_admin_server" not in config["runtimeConfig"]
    assert "env" not in config

    del os.environ["CRAWLOS_DATABASE_URL"]
    del os.environ["CRAWLOS_SYSTEM_DATABASE_URL"]


def test_overwrite_config_minimal(mocker):
    mock_config = """
    name: "stock-prices"
    language: "python"
    database:
        migrate:
            - alembic upgrade head
    telemetry:
        OTLPExporter:
            logsEndpoint: thelogsendpoint
            tracesEndpoint:  thetracesendpoint
    runtimeConfig:
        start:
            - "a start command"
        setup:
            - "echo 'hello'"
    """
    mocker.patch(
        "builtins.open", side_effect=generate_mock_open("crawlos-config.yaml", mock_config)
    )

    provided_config: ConfigFile = {
        "name": "test-app",
        "crawlos_system_schema": "foobar",
    }

    exported_db_url = "postgres://crawlosadmin:pwd@hostname:1234/appdbname?connect_timeout=10000&sslmode=require&sslrootcert=cert.pem"
    os.environ["CRAWLOS_DATABASE_URL"] = exported_db_url
    exported_sys_db_url = "postgres://crawlosadmin:pwd@hostname:1234/appdbname_crawlos_sys?connect_timeout=10000&sslmode=require&sslrootcert=cert.pem"
    os.environ["CRAWLOS_SYSTEM_DATABASE_URL"] = exported_sys_db_url

    config = overwrite_config(provided_config)

    assert config["name"] == "stock-prices"
    assert config["database_url"] == exported_db_url
    assert config["system_database_url"] == exported_sys_db_url
    assert config["crawlos_system_schema"] == "crawlos"
    assert config["telemetry"]["OTLPExporter"]["tracesEndpoint"] == [
        "thetracesendpoint"
    ]
    assert config["telemetry"]["OTLPExporter"]["logsEndpoint"] == ["thelogsendpoint"]
    assert "runtimeConfig" not in config
    assert "env" not in config

    del os.environ["CRAWLOS_DATABASE_URL"]
    del os.environ["CRAWLOS_SYSTEM_DATABASE_URL"]


def test_overwrite_config_has_telemetry(mocker):
    mock_config = """
    name: "stock-prices"
    language: "python"
    database:
        migrate:
            - alembic upgrade head
    telemetry:
        OTLPExporter:
            logsEndpoint: thelogsendpoint
            tracesEndpoint:  thetracesendpoint
    runtimeConfig:
        start:
            - "a start command"
        setup:
            - "echo 'hello'"
    """
    mocker.patch(
        "builtins.open", side_effect=generate_mock_open("crawlos-config.yaml", mock_config)
    )

    provided_config: ConfigFile = {
        "name": "test-app",
        "telemetry": {"logs": {"logLevel": "DEBUG"}},
    }

    exported_db_url = "postgres://crawlosadmin:pwd@hostname:1234/appdbname?connect_timeout=10000&sslmode=require&sslrootcert=cert.pem"
    os.environ["CRAWLOS_DATABASE_URL"] = exported_db_url
    exported_sys_db_url = "postgres://crawlosadmin:pwd@hostname:1234/appdbname_crawlos_sys?connect_timeout=10000&sslmode=require&sslrootcert=cert.pem"
    os.environ["CRAWLOS_SYSTEM_DATABASE_URL"] = exported_sys_db_url

    config = overwrite_config(provided_config)

    assert config["name"] == "stock-prices"
    assert config["database_url"] == exported_db_url
    assert config["system_database_url"] == exported_sys_db_url
    assert config["telemetry"]["OTLPExporter"]["tracesEndpoint"] == [
        "thetracesendpoint"
    ]
    assert config["telemetry"]["OTLPExporter"]["logsEndpoint"] == ["thelogsendpoint"]
    assert config["telemetry"]["logs"]["logLevel"] == "DEBUG"
    assert "runtimeConfig" not in config
    assert "env" not in config

    del os.environ["CRAWLOS_DATABASE_URL"]
    del os.environ["CRAWLOS_SYSTEM_DATABASE_URL"]


# Not expected in practice, but exercise the code path
def test_overwrite_config_no_telemetry_in_file(mocker):
    mock_config = """
    name: "stock-prices"
    language: "python"
    """
    mocker.patch(
        "builtins.open", side_effect=generate_mock_open("crawlos-config.yaml", mock_config)
    )

    provided_config: ConfigFile = {
        "name": "test-app",
        "telemetry": {"logs": {"logLevel": "DEBUG"}},
    }

    exported_db_url = "postgres://crawlosadmin:pwd@hostname:1234/appdbname?connect_timeout=10000&sslmode=require&sslrootcert=cert.pem"
    os.environ["CRAWLOS_DATABASE_URL"] = exported_db_url
    exported_sys_db_url = "postgres://crawlosadmin:pwd@hostname:1234/appdbname_crawlos_sys?connect_timeout=10000&sslmode=require&sslrootcert=cert.pem"
    os.environ["CRAWLOS_SYSTEM_DATABASE_URL"] = exported_sys_db_url

    config = overwrite_config(provided_config)
    # Test that telemetry from provided_config is preserved
    assert config["database_url"] == exported_db_url
    assert config["system_database_url"] == exported_sys_db_url
    assert config["telemetry"]["logs"]["logLevel"] == "DEBUG"
    assert config["telemetry"]["OTLPExporter"] == {
        "tracesEndpoint": [],
        "logsEndpoint": [],
    }

    del os.environ["CRAWLOS_DATABASE_URL"]
    del os.environ["CRAWLOS_SYSTEM_DATABASE_URL"]


# Not expected in practice, but exercise the code path
def test_overwrite_config_no_otlp_in_file(mocker):
    mock_config = """
    name: "stock-prices"
    language: "python"
    telemetry:
        logs:
            logLevel: INFO
    """
    mocker.patch(
        "builtins.open", side_effect=generate_mock_open("crawlos-config.yaml", mock_config)
    )

    provided_config: ConfigFile = {
        "name": "test-app",
        "telemetry": {
            "OTLPExporter": {
                "tracesEndpoint": ["original-trace"],
                "logsEndpoint": ["original-log"],
            }
        },
    }

    exported_db_url = "postgres://crawlosadmin:pwd@hostname:1234/appdbname?connect_timeout=10000&sslmode=require&sslrootcert=cert.pem"
    os.environ["CRAWLOS_DATABASE_URL"] = exported_db_url
    exported_sys_db_url = "postgres://crawlosadmin:pwd@hostname:1234/appdbname_crawlos_sys?connect_timeout=10000&sslmode=require&sslrootcert=cert.pem"
    os.environ["CRAWLOS_SYSTEM_DATABASE_URL"] = exported_sys_db_url

    config = overwrite_config(provided_config)
    assert config["database_url"] == exported_db_url
    assert config["system_database_url"] == exported_sys_db_url
    # Test that OTLPExporter from provided_config is preserved
    assert config["telemetry"]["OTLPExporter"]["tracesEndpoint"] == ["original-trace"]
    assert config["telemetry"]["OTLPExporter"]["logsEndpoint"] == ["original-log"]
    assert "logs" not in config["telemetry"]

    del os.environ["CRAWLOS_DATABASE_URL"]
    del os.environ["CRAWLOS_SYSTEM_DATABASE_URL"]


def test_overwrite_config_with_provided_database_url(mocker):
    mock_config = """
    name: "stock-prices"
    language: "python"
    database:
        migrate:
            - alembic upgrade head
    telemetry:
        OTLPExporter:
            logsEndpoint: thelogsendpoint
            tracesEndpoint:  thetracesendpoint
    runtimeConfig:
        start:
            - "a start command"
        setup:
            - "echo 'hello'"
    """
    mocker.patch(
        "builtins.open", side_effect=generate_mock_open("crawlos-config.yaml", mock_config)
    )

    provided_config: ConfigFile = {
        "name": "test-app",
        "database_url": "ignored",
    }

    exported_db_url = "postgres://crawlosadmin:pwd@hostname:1234/appdbname?connect_timeout=10000&sslmode=require&sslrootcert=cert.pem"
    os.environ["CRAWLOS_DATABASE_URL"] = exported_db_url
    exported_sys_db_url = "postgres://crawlosadmin:pwd@hostname:1234/appdbname_crawlos_sys?connect_timeout=10000&sslmode=require&sslrootcert=cert.pem"
    os.environ["CRAWLOS_SYSTEM_DATABASE_URL"] = exported_sys_db_url

    config = overwrite_config(provided_config)

    assert config["name"] == "stock-prices"
    assert config["database_url"] == exported_db_url
    assert config["system_database_url"] == exported_sys_db_url
    assert config["telemetry"]["OTLPExporter"]["tracesEndpoint"] == [
        "thetracesendpoint"
    ]
    assert config["telemetry"]["OTLPExporter"]["logsEndpoint"] == ["thelogsendpoint"]
    assert "runtimeConfig" not in config
    assert "env" not in config

    del os.environ["CRAWLOS_DATABASE_URL"]
    del os.environ["CRAWLOS_SYSTEM_DATABASE_URL"]


def test_overwrite_config_missing_crawlos_database_url(mocker):
    mock_config = """
    name: "stock-prices"
    """

    mocker.patch(
        "builtins.open", side_effect=generate_mock_open("crawlos-config.yaml", mock_config)
    )

    provided_config: ConfigFile = {
        "name": "test-app",
    }
    with pytest.raises(CRAWLOSInitializationError) as exc_info:
        overwrite_config(provided_config)
    assert (
        "CRAWLOS_DATABASE_URL environment variable is not set. This is required to connect to the database."
        in str(exc_info.value)
    )


####################
# DATABASES CONNECTION POOLS
####################


def test_configured_pool_default():
    CRAWLOS.destroy()
    config: CRAWLOSConfig = {
        "name": "test-app",
        "database_url": f"postgres://postgres:{quote(os.environ.get('PGPASSWORD', 'crawlos'))}@localhost:5432/postgres",
    }

    crawlos = CRAWLOS(config=config)
    crawlos.launch()
    assert crawlos._app_db.engine.pool._pool.maxsize == 20
    assert crawlos._app_db.engine.pool._timeout == 30
    assert crawlos._app_db.engine.pool._max_overflow == 0
    assert crawlos._app_db.engine.pool._pre_ping == True

    assert crawlos._sys_db.engine.pool._pool.maxsize == 20
    assert crawlos._sys_db.engine.pool._timeout == 30
    assert crawlos._sys_db.engine.pool._max_overflow == 0
    assert crawlos._sys_db.engine.pool._pre_ping == True

    # force the release of connections so we can intercept on connect.
    app_db_engine = crawlos._app_db.engine
    app_db_engine.dispose()

    @event.listens_for(app_db_engine, "connect")
    def inspect_connection(dbapi_connection, connection_record):
        connect_timeout = dbapi_connection.info.get_parameters()["connect_timeout"]
        assert connect_timeout == "10"

    with app_db_engine.connect() as conn:
        pass

    crawlos.destroy()


def test_configured_pool_custom_url():
    CRAWLOS.destroy()
    config: CRAWLOSConfig = {
        "name": "test-app",
        "database_url": f"postgres://postgres:{quote(os.environ.get('PGPASSWORD', 'crawlos'))}@localhost:5432/postgres",
        "system_database_url": f"postgres://postgres:{quote(os.environ.get('PGPASSWORD', 'crawlos'))}@localhost:5432/crawlostesturl",
    }

    crawlos = CRAWLOS(config=config)
    crawlos.launch()
    assert "postgres" in crawlos._app_db.engine.url
    assert "crawlostesturl" in crawlos._sys_db.engine.url

    crawlos.destroy()


def test_configured_pool_user_provided():
    CRAWLOS.destroy()
    config: CRAWLOSConfig = {
        "name": "test-app",
        "sys_db_pool_size": 43,
        "database_url": f"postgres://postgres:{quote(os.environ.get('PGPASSWORD', 'crawlos'))}@localhost:5432/postgres",
        "db_engine_kwargs": {
            "pool_size": 22,
            "pool_timeout": 42,
            "max_overflow": 27,
            "pool_pre_ping": True,
            "connect_args": {"connect_timeout": 7},
        },
    }

    crawlos = CRAWLOS(config=config)
    crawlos.launch()
    assert crawlos._app_db.engine.pool._pool.maxsize == 22
    assert crawlos._app_db.engine.pool._timeout == 42
    assert crawlos._app_db.engine.pool._max_overflow == 27
    assert crawlos._app_db.engine.pool._pre_ping == True

    assert crawlos._sys_db.engine.pool._pool.maxsize == 43
    assert crawlos._sys_db.engine.pool._timeout == 42
    assert crawlos._sys_db.engine.pool._max_overflow == 27
    assert crawlos._sys_db.engine.pool._pre_ping == True

    # force the release of connections so we can intercept on connect.
    app_db_engine = crawlos._app_db.engine
    app_db_engine.dispose()

    @event.listens_for(app_db_engine, "connect")
    def inspect_connection(dbapi_connection, connection_record):
        connect_timeout = dbapi_connection.info.get_parameters()["connect_timeout"]
        assert connect_timeout == "7"

    with app_db_engine.connect() as conn:
        pass

    crawlos.destroy()


def test_configured_pool_user_provided_dburl_connect_timeout():
    CRAWLOS.destroy()
    config: CRAWLOSConfig = {
        "name": "test-app",
        "sys_db_pool_size": 43,
        "database_url": f"postgres://postgres:{quote(os.environ.get('PGPASSWORD', 'crawlos'))}@localhost:5432/postgres?connect_timeout=22",
        "db_engine_kwargs": {
            "pool_size": 22,
            "pool_timeout": 42,
            "max_overflow": 27,
            "pool_pre_ping": True,
        },
    }

    crawlos = CRAWLOS(config=config)
    crawlos.launch()
    assert crawlos._app_db.engine.pool._pool.maxsize == 22
    assert crawlos._app_db.engine.pool._timeout == 42
    assert crawlos._app_db.engine.pool._max_overflow == 27
    assert crawlos._app_db.engine.pool._pre_ping == True

    assert crawlos._sys_db.engine.pool._pool.maxsize == 43
    assert crawlos._sys_db.engine.pool._timeout == 42
    assert crawlos._sys_db.engine.pool._max_overflow == 27
    assert crawlos._sys_db.engine.pool._pre_ping == True

    # force the release of connections so we can intercept on connect.
    app_db_engine = crawlos._app_db.engine
    app_db_engine.dispose()

    @event.listens_for(app_db_engine, "connect")
    def inspect_connection(dbapi_connection, connection_record):
        connect_timeout = dbapi_connection.info.get_parameters()["connect_timeout"]
        assert connect_timeout == "22"

    with app_db_engine.connect() as conn:
        pass

    crawlos.destroy()


def test_configured_pool_user_provided_dburl_connect_timeout_precedence():
    CRAWLOS.destroy()
    config: CRAWLOSConfig = {
        "name": "test-app",
        "sys_db_pool_size": 43,
        "database_url": f"postgres://postgres:{quote(os.environ.get('PGPASSWORD', 'crawlos'))}@localhost:5432/postgres?connect_timeout=22",  # connect_args will take precedence
        "db_engine_kwargs": {
            "pool_size": 22,
            "pool_timeout": 42,
            "max_overflow": 27,
            "pool_pre_ping": True,
            "connect_args": {"connect_timeout": 7},
        },
    }

    crawlos = CRAWLOS(config=config)
    crawlos.launch()
    assert crawlos._app_db.engine.pool._pool.maxsize == 22
    assert crawlos._app_db.engine.pool._timeout == 42
    assert crawlos._app_db.engine.pool._max_overflow == 27
    assert crawlos._app_db.engine.pool._pre_ping == True

    assert crawlos._sys_db.engine.pool._pool.maxsize == 43
    assert crawlos._sys_db.engine.pool._timeout == 42
    assert crawlos._sys_db.engine.pool._max_overflow == 27
    assert crawlos._sys_db.engine.pool._pre_ping == True

    # force the release of connections so we can intercept on connect.
    app_db_engine = crawlos._app_db.engine
    app_db_engine.dispose()

    @event.listens_for(app_db_engine, "connect")
    def inspect_connection(dbapi_connection, connection_record):
        connect_timeout = dbapi_connection.info.get_parameters()["connect_timeout"]
        assert connect_timeout == "7"

    with app_db_engine.connect() as conn:
        pass

    crawlos.destroy()


def test_pool_connection_times_out_by_default():
    import socket

    ipv4_addr = socket.gethostbyname("example.com")

    CRAWLOS.destroy()
    config: CRAWLOSConfig = {
        "name": "test-app",
        "database_url": f"postgres://postgres:crawlos@{ipv4_addr}/postgres",
    }

    crawlos = CRAWLOS(config=config)
    with pytest.raises(OperationalError) as exc_info:
        crawlos.launch()

    assert "timeout" in str(exc_info.value).lower()
    crawlos.destroy()


def test_log_config(crawlos: CRAWLOS):
    CRAWLOS.destroy(destroy_registry=True)
    config: CRAWLOSConfig = {
        "name": "test-app",
        "log_level": "DEBUG",
        "console_log_level": "ERROR",
        "otlp_log_level": "INFO",
        "enable_otlp": False,
    }
    crawlos = CRAWLOS(config=config)
    CRAWLOS.launch()
    assert any(
        h.level == 40 for h in crawlos.logger.handlers
    )  # at least one handler at ERROR
    CRAWLOS.destroy(destroy_registry=True)


def test_null_pool(crawlos: CRAWLOS, config: CRAWLOSConfig):
    CRAWLOS.destroy(destroy_registry=True)
    config["db_engine_kwargs"] = {"poolclass": NullPool}
    crawlos = CRAWLOS(config=config)
    CRAWLOS.launch()
    assert isinstance(crawlos._sys_db.engine.pool, NullPool)
    CRAWLOS.destroy(destroy_registry=True)


def test_conductor_executor_metadata_valid():
    CRAWLOS.destroy()
    config: CRAWLOSConfig = {
        "name": "test-app",
        "conductor_executor_metadata": {"region": "us-east-1", "instance": 42},
    }
    crawlos = CRAWLOS(config=config)
    assert crawlos._conductor_executor_metadata == {"region": "us-east-1", "instance": 42}
    crawlos.destroy()


def test_conductor_executor_metadata_not_serializable():
    CRAWLOS.destroy()
    config: CRAWLOSConfig = {
        "name": "test-app",
        "conductor_executor_metadata": {"bad": object()},
    }
    with pytest.raises(CRAWLOSException):
        CRAWLOS(config=config)
    CRAWLOS.destroy()
