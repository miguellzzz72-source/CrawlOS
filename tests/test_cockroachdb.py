import os

import pytest
from sqlalchemy import create_engine

from crawlos import CRAWLOS, CRAWLOSConfig, Queue


def test_cockroachdb() -> None:
    database_url = os.environ.get("CRAWLOS_COCKROACHDB_URL")
    if database_url is None:
        pytest.skip("No CockroachDB database URL provided")

    key = "key"
    value = "value"

    @CRAWLOS.workflow()
    def workflow() -> str:
        CRAWLOS.set_event(key, value)
        message: str = CRAWLOS.recv()
        return message

    queue = Queue("queue")

    try:
        engine = create_engine(database_url)
        config: CRAWLOSConfig = {
            "name": "cockroachdb-test",
            "system_database_url": database_url,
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
