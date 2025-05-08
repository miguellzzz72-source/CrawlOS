import glob
import os
import subprocess
import time
from typing import Any, Generator, Tuple
from urllib.parse import quote

import pytest
import sqlalchemy as sa
from fastapi import FastAPI
from flask import Flask

from crawlos import CRAWLOS, CRAWLOSClient, CRAWLOSConfig
from crawlos._app_db import ApplicationDatabase
from crawlos._crawlos_config import translate_crawlos_config_to_config_file
from crawlos._schemas.system_database import SystemSchema
from crawlos._sys_db import SystemDatabase


@pytest.fixture(scope="session")
def build_wheel() -> str:
    subprocess.check_call(["pdm", "build"])
    wheel_files = glob.glob(os.path.join("dist", "*.whl"))
    assert len(wheel_files) == 1
    return wheel_files[0]


def default_config() -> CRAWLOSConfig:
    return {
        "name": "test-app",
        "database_url": f"postgresql://postgres:{quote(os.environ.get('PGPASSWORD', 'crawlos'), safe='')}@localhost:5432/crawlostestpy",
    }


@pytest.fixture()
def config() -> CRAWLOSConfig:
    return default_config()


@pytest.fixture()
def sys_db(config: CRAWLOSConfig) -> Generator[SystemDatabase, Any, None]:
    assert config["database_url"] is not None
    sys_db = SystemDatabase(
        database_url=config["database_url"],
        engine_kwargs={
            "pool_timeout": 30,
            "max_overflow": 0,
            "pool_size": 2,
            "connect_args": {"connect_timeout": 30},
        },
    )
    sys_db.run_migrations()
    yield sys_db
    sys_db.destroy()


@pytest.fixture()
def app_db(config: CRAWLOSConfig) -> Generator[ApplicationDatabase, Any, None]:
    assert config["database_url"] is not None
    app_db = ApplicationDatabase(
        database_url=config["database_url"],
        engine_kwargs={
            "pool_timeout": 30,
            "max_overflow": 0,
            "pool_size": 2,
            "connect_args": {"connect_timeout": 30},
        },
    )
    app_db.run_migrations()
    yield app_db
    app_db.destroy()


@pytest.fixture(scope="session")
def postgres_db_engine() -> sa.Engine:
    cfg = default_config()
    assert cfg["database_url"] is not None
    return sa.create_engine(
        sa.make_url(cfg["database_url"]).set(
            drivername="postgresql+psycopg",
            database="postgres",
        ),
        connect_args={
            "connect_timeout": 30,
        },
    )


@pytest.fixture()
def cleanup_test_databases(config: CRAWLOSConfig, postgres_db_engine: sa.Engine) -> None:
    assert config["database_url"] is not None
    app_db_name = sa.make_url(config["database_url"]).database
    sys_db_name = f"{app_db_name}_crawlos_sys"

    with postgres_db_engine.connect() as connection:
        connection.execution_options(isolation_level="AUTOCOMMIT")
        connection.execute(
            sa.text(
                f"""
            SELECT pg_terminate_backend(pg_stat_activity.pid)
            FROM pg_stat_activity
            WHERE pg_stat_activity.datname = '{app_db_name}'
            AND pid <> pg_backend_pid()
        """
            )
        )
        connection.execute(sa.text(f"DROP DATABASE IF EXISTS {app_db_name}"))
        connection.execute(
            sa.text(
                f"""
            SELECT pg_terminate_backend(pg_stat_activity.pid)
            FROM pg_stat_activity
            WHERE pg_stat_activity.datname = '{sys_db_name}'
            AND pid <> pg_backend_pid()
        """
            )
        )
        connection.execute(sa.text(f"DROP DATABASE IF EXISTS {sys_db_name}"))

    # Clean up environment variables
    os.environ.pop("CRAWLOS__VMID") if "CRAWLOS__VMID" in os.environ else None
    os.environ.pop("CRAWLOS__APPVERSION") if "CRAWLOS__APPVERSION" in os.environ else None
    os.environ.pop("CRAWLOS__APPID") if "CRAWLOS__APPID" in os.environ else None


@pytest.fixture()
def crawlos(
    config: CRAWLOSConfig, cleanup_test_databases: None
) -> Generator[CRAWLOS, Any, None]:
    CRAWLOS.destroy(destroy_registry=True)

    # This launches for test convenience.
    #    Tests add to running CRAWLOS and then call stuff without adding
    #     launch themselves.
    # If your test is tricky and has a problem with this, use a different
    #   fixture that does not launch.
    crawlos = CRAWLOS(config=config)
    CRAWLOS.launch()

    yield crawlos
    CRAWLOS.destroy(destroy_registry=True)


@pytest.fixture()
def client(config: CRAWLOSConfig) -> Generator[CRAWLOSClient, Any, None]:
    assert config["database_url"] is not None
    client = CRAWLOSClient(config["database_url"])
    yield client
    client.destroy()


@pytest.fixture()
def crawlos_fastapi(
    config: CRAWLOSConfig, cleanup_test_databases: None
) -> Generator[Tuple[CRAWLOS, FastAPI], Any, None]:
    CRAWLOS.destroy(destroy_registry=True)
    app = FastAPI()
    crawlos = CRAWLOS(fastapi=app, config=config)

    # This is for test convenience.
    #    Usually fastapi itself does launch, but we are not completing the fastapi lifecycle
    CRAWLOS.launch()

    yield crawlos, app
    CRAWLOS.destroy(destroy_registry=True)


@pytest.fixture()
def crawlos_flask(
    config: CRAWLOSConfig, cleanup_test_databases: None
) -> Generator[Tuple[CRAWLOS, Flask], Any, None]:
    CRAWLOS.destroy(destroy_registry=True)
    app = Flask(__name__)

    crawlos = CRAWLOS(flask=app, config=config)

    # This is for test convenience.
    #    Usually fastapi itself does launch, but we are not completing the fastapi lifecycle
    CRAWLOS.launch()

    yield crawlos, app
    CRAWLOS.destroy(destroy_registry=True)


# Pretty-print test names
def pytest_collection_modifyitems(session: Any, config: Any, items: Any) -> None:
    for item in items:
        item._nodeid = "\n" + item.nodeid + "\n"


def queue_entries_are_cleaned_up(crawlos: CRAWLOS) -> bool:
    max_tries = 10
    success = False
    for i in range(max_tries):
        with crawlos._sys_db.engine.begin() as c:
            query = sa.select(sa.func.count()).select_from(SystemSchema.workflow_queue)
            row = c.execute(query).fetchone()
            assert row is not None
            count = row[0]
            if count == 0:
                success = True
                break
        time.sleep(1)
    return success
