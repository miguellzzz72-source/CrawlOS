import os
from urllib.parse import urlparse, urlunparse

import pytest
from sqlalchemy import create_engine, text

from crawlos import CRAWLOS, CRAWLOSConfig, Queue


def test_cockroachdb() -> None:
    database_url = os.environ.get("CRAWLOS_COCKROACHDB_URL")
    if database_url is None:
        pytest.skip("No CockroachDB database URL provided")

    # Drop and recreate the crawlos_test database using the provided URL
    default_engine = create_engine(database_url, isolation_level="AUTOCOMMIT")
    with default_engine.connect() as conn:
        conn.execute(text("DROP DATABASE IF EXISTS crawlos_test CASCADE"))
        conn.execute(text("CREATE DATABASE crawlos_test"))
    default_engine.dispose()

    # Use the crawlos_test database for the test
    parsed = urlparse(database_url)
    test_url = urlunparse(parsed._replace(path="/crawlos_test"))

    key = "key"
    value = "value"

    @CRAWLOS.workflow()
    def workflow() -> str:
        CRAWLOS.set_event(key, value)
        message: str = CRAWLOS.recv()
        return message

    queue = Queue("queue")

    try:
        engine = create_engine(test_url)
        config: CRAWLOSConfig = {
            "name": "cockroachdb-test",
            "system_database_url": test_url,
            "use_listen_notify": False,
            "system_database_engine": engine,
        }
        CRAWLOS(config=config)
        CRAWLOS.launch()
        handle = queue.enqueue(workflow)
        assert CRAWLOS.get_event(handle.workflow_id, key) == value
        CRAWLOS.send(handle.workflow_id, value)
        assert handle.get_result() == value
    finally:
        CRAWLOS.destroy(destroy_registry=True)
