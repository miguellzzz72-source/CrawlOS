import glob
import os
import subprocess
import sys
import time
from typing import Any, Generator, Tuple
from urllib.parse import quote, urlparse

import pytest
import sqlalchemy as sa
from fastapi import FastAPI
from flask import Flask

from crawlos import CRAWLOS, CRAWLOSClient, CRAWLOSConfig
from crawlos._app_db import ApplicationDatabase
from crawlos._crawlos_config import get_system_database_url
from crawlos._schemas.system_database import SystemSchema
from crawlos._sys_db import SystemDatabase


@pytest.fixture(scope="session")
def build_wheel() -> str:
    subprocess.check_call(["pdm", "build"])
    wheel_files = glob.glob(os.path.join("dist", "*.whl"))
    assert len(wheel_files) == 1
    return wheel_files[0]


def using_sqlite() -> bool:
    return os.environ.get("CRAWLOS_DATABASE", None) == "SQLITE"


@pytest.fixture()
def skip_with_sqlite() -> None:
    if using_sqlite():
        pytest.skip("Skipping test when testing SQLite")


@pytest.fixture()
def skip_with_sqlite_imprecise_time() -> None:
    if using_sqlite() and sys.version_info < (3, 12):
        pytest.skip(
            "Skipping test when testing SQLite on Python version <3.12 as SQLite lacks ms-precision timestamps"
        )


def default_config() -> CRAWLOSConfig:
    return {
        "name": "test-app",
        "database_url": (
            "sqlite:///test.sqlite"
            if using_sqlite()
            else f"postgresql://postgres:{quote(os.environ.get('PGPASSWORD', 'crawlos'), safe='')}@localhost:5432/crawlostestpy"
        ),
    }


@pytest.fixture()
def config() -> CRAWLOSConfig:
    return default_config()


@pytest.fixture(scope="session")
def db_engine() -> Generator[sa.Engine, Any, None]:
    cfg = default_config()
    assert cfg["database_url"] is not None
    if using_sqlite():
        engine = sa.create_engine(cfg["database_url"])
        yield engine
    else:
        engine = sa.create_engine(
            sa.make_url(cfg["database_url"]).set(
                drivername="postgresql+psycopg",
                database="postgres",
            ),
            connect_args={
                "connect_timeout": 30,
            },
        )
        yield engine
    engine.dispose()


@pytest.fixture()
def cleanup_test_databases(config: CRAWLOSConfig, db_engine: sa.Engine) -> None:
    assert config["database_url"] is not None
    database_url = config["database_url"]

    if using_sqlite():
        # For SQLite, delete the database files
        # Extract file path from SQLite URL
        parsed_url = sa.make_url(database_url)
        db_path = parsed_url.database
        assert db_path is not None

        # Remove the database files if they exist
        if os.path.exists(db_path):
            os.remove(db_path)
    else:
        # For PostgreSQL, drop the databases
        app_db_name = sa.make_url(database_url).database
        sys_db_name = f"{app_db_name}_crawlos_sys"

        with db_engine.connect() as connection:
            connection.execution_options(isolation_level="AUTOCOMMIT")
            connection.execute(
                sa.text(f"DROP DATABASE IF EXISTS {app_db_name} WITH (FORCE)")
            )
            connection.execute(
                sa.text(f"DROP DATABASE IF EXISTS {sys_db_name} WITH (FORCE)")
            )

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
def client(config: CRAWLOSConfig, crawlos: CRAWLOS) -> Generator[CRAWLOSClient, Any, None]:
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
            query = (
                sa.select(sa.func.count())
                .select_from(SystemSchema.workflow_status)
                .where(
                    sa.and_(
                        SystemSchema.workflow_status.c.queue_name.isnot(None),
                        SystemSchema.workflow_status.c.status.in_(
                            ["ENQUEUED", "PENDING"]
                        ),
                    )
                )
            )
            row = c.execute(query).fetchone()
            assert row is not None
            count = row[0]
            if count == 0:
                success = True
                break
        time.sleep(1)
    return success
