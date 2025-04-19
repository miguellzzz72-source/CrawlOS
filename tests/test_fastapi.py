import asyncio
import logging
import uuid
from contextlib import asynccontextmanager
from typing import Any, Tuple

import httpx
import pytest
import sqlalchemy as sa
import uvicorn
from fastapi import FastAPI
from fastapi.testclient import TestClient

# Public API
from crawlos import CRAWLOS, ConfigFile

# Private API because this is a unit test
from crawlos._context import assert_current_crawlos_context


def test_simple_endpoint(
    crawlos_fastapi: Tuple[CRAWLOS, FastAPI], caplog: pytest.LogCaptureFixture
) -> None:
    crawlos, app = crawlos_fastapi
    client = TestClient(app)

    @app.get("/endpoint/{var1}/{var2}")
    def test_endpoint(var1: str, var2: str) -> str:
        result = test_workflow(var1, var2)
        ctx = assert_current_crawlos_context()
        assert not ctx.is_within_workflow()
        return result

    @app.get("/workflow/{var1}/{var2}")
    @CRAWLOS.workflow()
    def test_workflow(var1: str, var2: str) -> str:
        CRAWLOS.span.set_attribute("test_key", "test_value")
        assert CRAWLOS.request is not None
        res1 = test_transaction(var1)
        res2 = test_step(var2)
        return res1 + res2

    @app.get("/transaction/{var}")
    @CRAWLOS.transaction()
    def test_transaction(var: str) -> str:
        rows = CRAWLOS.sql_session.execute(sa.text("SELECT 1")).fetchall()
        return var + str(rows[0][0])

    @CRAWLOS.step()
    def test_step(var: str) -> str:
        return var

    original_propagate = logging.getLogger("crawlos").propagate
    caplog.set_level(logging.WARNING, "crawlos")
    logging.getLogger("crawlos").propagate = True

    response = client.get("/workflow/bob/bob")
    assert response.status_code == 200
    assert response.text == '"bob1bob"'
    assert caplog.text == ""

    response = client.get("/endpoint/bob/bob")
    assert response.status_code == 200
    assert response.text == '"bob1bob"'
    assert caplog.text == ""

    response = client.get("/transaction/bob")
    assert response.status_code == 200
    assert response.text == '"bob1"'
    assert caplog.text == ""

    # Reset logging
    logging.getLogger("crawlos").propagate = original_propagate


def test_start_workflow(crawlos_fastapi: Tuple[CRAWLOS, FastAPI]) -> None:
    crawlos, app = crawlos_fastapi
    client = TestClient(app)

    @app.get("/{var1}/{var2}")
    def test_endpoint(var1: str, var2: str) -> str:
        handle = crawlos.start_workflow(test_workflow, var1, var2)
        context = assert_current_crawlos_context()
        assert not context.is_within_workflow()
        return handle.get_result()

    @CRAWLOS.workflow()
    def test_workflow(var1: str, var2: str) -> str:
        CRAWLOS.span.set_attribute("test_key", "test_value")
        assert CRAWLOS.request is not None
        res1 = test_transaction(var1)
        res2 = test_step(var2)
        return res1 + res2

    @CRAWLOS.transaction()
    def test_transaction(var: str) -> str:
        rows = CRAWLOS.sql_session.execute(sa.text("SELECT 1")).fetchall()
        return var + str(rows[0][0])

    @CRAWLOS.step()
    def test_step(var: str) -> str:
        return var

    response = client.get("/bob/bob")
    assert response.status_code == 200
    assert response.text == '"bob1bob"'


def test_endpoint_recovery(crawlos_fastapi: Tuple[CRAWLOS, FastAPI]) -> None:
    crawlos, app = crawlos_fastapi
    client = TestClient(app)

    wfuuid = str(uuid.uuid4())

    @CRAWLOS.workflow()
    def test_workflow(var1: str) -> tuple[str, str]:
        assert CRAWLOS.request is not None
        return var1, CRAWLOS.workflow_id

    @app.get("/{var1}/{var2}")
    def test_endpoint(var1: str, var2: str) -> dict[str, str]:
        assert (
            CRAWLOS.request is not None
            and CRAWLOS.request.headers["crawlos-idempotency-key"] == wfuuid
        )
        res1, id1 = test_workflow(var1)
        res2, id2 = test_workflow(var2)
        return {"res1": res1, "res2": res2, "id1": id1, "id2": id2}

    response = client.get("/a/b", headers={"crawlos-idempotency-key": wfuuid})
    assert response.status_code == 200
    assert response.json().get("res1") == "a"
    assert response.json().get("res2") == "b"
    assert response.json().get("id1") == wfuuid
    assert response.json().get("id2") != wfuuid

    # Change the workflow status to pending
    crawlos._sys_db.update_workflow_status(
        {
            "workflow_uuid": wfuuid,
            "status": "PENDING",
            "name": test_workflow.__qualname__,
            "class_name": None,
            "config_name": None,
            "output": None,
            "error": None,
            "executor_id": None,
            "app_id": None,
            "app_version": None,
            "request": None,
            "recovery_attempts": None,
            "authenticated_user": None,
            "authenticated_roles": None,
            "assumed_role": None,
            "queue_name": None,
            "created_at": None,
            "updated_at": None,
            "workflow_timeout_ms": None,
            "workflow_deadline_epoch_ms": None,
        }
    )

    # Recovery should execute the workflow again but skip the transaction
    workflow_handles = CRAWLOS._recover_pending_workflows()
    assert len(workflow_handles) == 1
    assert workflow_handles[0].get_result() == ("a", wfuuid)


@pytest.mark.asyncio
async def test_custom_lifespan(
    config: ConfigFile, cleanup_test_databases: None
) -> None:
    resource = None
    port = 8000

    @asynccontextmanager  # pyright: ignore
    async def lifespan(app: FastAPI) -> Any:
        nonlocal resource
        resource = 1
        yield
        resource = None

    app = FastAPI(lifespan=lifespan)

    CRAWLOS.destroy()
    CRAWLOS(fastapi=app, config=config)

    @app.get("/")
    @CRAWLOS.workflow()
    async def resource_workflow() -> Any:
        return {"resource": resource}

    uvicorn_config = uvicorn.Config(
        app=app, host="127.0.0.1", port=port, log_level="error"
    )
    server = uvicorn.Server(config=uvicorn_config)

    # Run server in background task
    server_task = asyncio.create_task(server.serve())
    await asyncio.sleep(0.2)  # Give server time to start

    async with httpx.AsyncClient() as client:
        r = await client.get(f"http://127.0.0.1:{port}")
        assert r.json()["resource"] == 1

    server.should_exit = True
    await server_task
    assert resource is None


def test_stacked_decorators_wf(crawlos_fastapi: Tuple[CRAWLOS, FastAPI]) -> None:
    crawlos, app = crawlos_fastapi
    client = TestClient(app)

    @app.get("/endpoint/{var1}/{var2}")
    @CRAWLOS.workflow()
    async def test_endpoint(var1: str, var2: str) -> str:
        return f"{var1}, {var2}!"

    response = client.get("/endpoint/plums/deify")
    assert response.status_code == 200
    assert response.text == '"plums, deify!"'


def test_stacked_decorators_step(crawlos_fastapi: Tuple[CRAWLOS, FastAPI]) -> None:
    crawlos, app = crawlos_fastapi
    client = TestClient(app)

    @app.get("/endpoint/{var1}/{var2}")
    @CRAWLOS.step()
    async def test_endpoint(var1: str, var2: str) -> str:
        return f"{var1}, {var2}!"

    response = client.get("/endpoint/plums/deify")
    assert response.status_code == 200
    assert response.text == '"plums, deify!"'
