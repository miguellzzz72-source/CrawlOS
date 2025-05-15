import os
import random
import threading
import time
from typing import Any, Generator, Optional
from urllib.parse import quote

import pytest
import sqlalchemy as sa

from crawlos import CRAWLOS, CRAWLOSConfig
from crawlos._docker_pg_helper import start_docker_pg, stop_docker_pg


@pytest.fixture()
def config() -> CRAWLOSConfig:
    return {
        "name": "test-app",
        "database_url": f"postgresql://postgres:{quote(os.environ.get('PGPASSWORD', 'crawlos'), safe='')}@localhost:5432/crawlostestpy",
    }


@pytest.fixture()
def postgres(config: CRAWLOSConfig) -> Generator[None, Any, None]:
    start_docker_pg()
    yield
    stop_docker_pg()


@pytest.fixture()
def cleanup_test_databases(config: CRAWLOSConfig, postgres: None) -> None:
    assert config["database_url"] is not None
    engine = sa.create_engine(
        sa.make_url(config["database_url"]).set(
            drivername="postgresql+psycopg",
            database="postgres",
        ),
        connect_args={
            "connect_timeout": 30,
        },
    )
    app_db_name = sa.make_url(config["database_url"]).database
    sys_db_name = f"{app_db_name}_crawlos_sys"

    with engine.connect() as connection:
        connection.execution_options(isolation_level="AUTOCOMMIT")
        connection.execute(
            sa.text(f"DROP DATABASE IF EXISTS {app_db_name} WITH (FORCE)")
        )
        connection.execute(
            sa.text(f"DROP DATABASE IF EXISTS {sys_db_name} WITH (FORCE)")
        )
    engine.dispose()


class PostgresChaosMonkey:

    def __init__(self) -> None:
        self.stop_event = threading.Event()
        self.chaos_thread: Optional[threading.Thread] = None

    def start(self) -> None:
        def _chaos_thread() -> None:
            while not self.stop_event.is_set():
                wait_time = random.uniform(5, 20)
                if not self.stop_event.wait(wait_time):
                    print(
                        f"🐒 ChaosMonkey strikes after {wait_time:.2f} seconds! Restarting Postgres..."
                    )
                    stop_docker_pg()
                    down_time = random.uniform(0, 5)
                    time.sleep(down_time)
                    start_docker_pg()

        self.stop_event.clear()
        self.chaos_thread = threading.Thread(target=_chaos_thread)
        self.chaos_thread.start()

    def stop(self) -> None:
        if self.chaos_thread is None:
            return
        self.stop_event.set()
        self.chaos_thread.join()


@pytest.fixture()
def crawlos(
    config: CRAWLOSConfig, cleanup_test_databases: None
) -> Generator[CRAWLOS, Any, None]:
    CRAWLOS.destroy(destroy_registry=True)
    crawlos = CRAWLOS(config=config)
    CRAWLOS.launch()
    monkey = PostgresChaosMonkey()
    monkey.start()
    yield crawlos
    monkey.stop()
    CRAWLOS.destroy(destroy_registry=True)
