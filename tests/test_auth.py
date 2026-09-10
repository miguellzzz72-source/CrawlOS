from typing import Awaitable, Callable, Tuple

import pytest
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.testclient import TestClient

# For tracing test
from opentelemetry.sdk import trace as tracesdk

# from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

# Public API
from crawlos import CRAWLOS, CRAWLOSContextSetAuth
from crawlos._error import CRAWLOSInitializationError, CRAWLOSNotAuthorizedError
from crawlos._sys_db import WorkflowStatusString
from tests.conftest import TestOtelType, retry_until_success, set_workflow_status


@pytest.mark.order(1)
def test_simple_endpoint(
    crawlos_fastapi: Tuple[CRAWLOS, FastAPI], setup_in_memory_otlp_collector: TestOtelType
) -> None:

    exporter, log_processor, log_exporter = setup_in_memory_otlp_collector
    crawlos, app = crawlos_fastapi

    @app.middleware("http")
    async def authMiddleware(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        with CRAWLOSContextSetAuth("user1", ["user", "engineer"]):
            response = await call_next(request)
            return response

    @app.get("/crawloserror")
    def test_crawlos_error() -> None:
        raise CRAWLOSNotAuthorizedError("test")

    @app.get("/crawlosinternalerror")
    def test_crawlos_error_internal() -> None:
        raise CRAWLOSInitializationError("oh no")

    @app.get("/open/{var1}")
    @CRAWLOS.required_roles([])
    @CRAWLOS.workflow()
    def test_open_endpoint(var1: str) -> str:
        return var1

    @app.get("/user/{var1}")
    @CRAWLOS.required_roles(["user"])
    @CRAWLOS.workflow()
    def test_user_endpoint(var1: str) -> str:
        assert CRAWLOS.assumed_role == "user"
        return var1

    @app.get("/engineer/{var1}")
    @CRAWLOS.required_roles(["engineer"])
    @CRAWLOS.workflow()
    def test_engineer_endpoint(var1: str) -> str:
        assert CRAWLOS.assumed_role == "engineer"
        return var1

    @app.get("/admin/{var1}")
    @CRAWLOS.required_roles(["admin"])
    @CRAWLOS.workflow()
    def test_admin_endpoint(var1: str) -> str:
        assert CRAWLOS.assumed_role == "admin"
        return var1

    @CRAWLOS.required_roles(["admin"])
    @CRAWLOS.workflow()
    def test_admin_endpoint_nh(var1: str) -> str:
        assert CRAWLOS.assumed_role == "admin"
        return var1

    @app.get("/adminalt/{var1}")
    def test_admin_handler(var1: str) -> str:
        return test_admin_endpoint_nh(var1)

    @app.get("/error")
    def test_error() -> None:
        raise HTTPException(status_code=401)

    client = TestClient(app)
    exporter.clear()

    response = client.get("/user/b")
    assert response.status_code == 200
    assert response.text == '"b"'

    # Test for roles set into span
    # Get the spans that were recorded
    spans = exporter.get_finished_spans()

    # Assert that we have two spans
    #  One is the handler span
    #  The other is the WF span
    assert len(spans) == 2
    assert spans[0].context is not None
    assert spans[1].context is not None

    span = spans[1]
    assert span.name == "/user/b"
    assert span.attributes is not None

    span = spans[0]
    assert span.name == test_user_endpoint.__qualname__
    assert span.parent is not None
    assert span.parent.span_id == spans[1].context.span_id
    assert span.attributes is not None
    assert span.attributes["authenticatedUser"] == "user1"
    assert span.attributes["authenticatedUserAssumedRole"] == "user"
    assert span.attributes["authenticatedUserRoles"] == '["user", "engineer"]'

    # Verify that there is one workflow for this user.
    wfl = CRAWLOS.list_workflows(user="user1")
    assert len(wfl) == 1
    wfs = CRAWLOS.get_workflow_status(wfl[0].workflow_id)
    assert wfs
    assert wfs.assumed_role == "user"
    assert wfs.authenticated_user == "user1"
    assert wfs.authenticated_roles == ["user", "engineer"]

    # Make sure predicate is actually applied
    wfl = CRAWLOS.list_workflows(user="user2")
    assert len(wfl) == 0

    response = client.get("/error")
    assert response.status_code == 401

    response = client.get("/crawloserror")
    assert response.status_code == 403

    response = client.get("/crawlosinternalerror")
    assert response.status_code == 500

    response = client.get("/open/a")
    assert response.status_code == 200
    assert response.text == '"a"'

    response = client.get("/engineer/c")
    assert response.status_code == 200
    assert response.text == '"c"'

    response = client.get("/adminalt/d")
    assert response.status_code == 403

    response = client.get("/admin/d")
    assert response.status_code == 403
    assert (
        response.text
        == '{"message":"Function test_simple_endpoint.<locals>.test_admin_endpoint has required roles, but user is not authenticated for any of them","crawlos_error_code":"8","crawlos_error":"CRAWLOSNotAuthorizedError"}'
    )


def test_roles_recovery(crawlos: CRAWLOS) -> None:

    @CRAWLOS.required_roles(["admin"])
    @CRAWLOS.workflow()
    def workflow() -> None:
        assert CRAWLOS.authenticated_roles == ["user", "admin"]
        assert CRAWLOS.authenticated_user == "admin"
        assert CRAWLOS.assumed_role == "admin"

    with CRAWLOSContextSetAuth("admin", ["user", "admin"]):
        handle = CRAWLOS.start_workflow(workflow)

    assert handle.get_result() is None

    # Recover the workflow, verify roles are set right
    set_workflow_status(crawlos._sys_db, handle.workflow_id, "PENDING")
    recovery_handles = CRAWLOS._recover_pending_workflows()
    assert len(recovery_handles) == 1
    recovery_handle = recovery_handles[0]
    assert recovery_handle.get_result() is None


@pytest.mark.asyncio
async def test_roles_recovery_async(crawlos: CRAWLOS) -> None:

    @CRAWLOS.required_roles(["admin"])
    @CRAWLOS.workflow()
    async def workflow() -> None:
        assert CRAWLOS.authenticated_roles == ["user", "admin"]
        assert CRAWLOS.authenticated_user == "admin"
        assert CRAWLOS.assumed_role == "admin"

    with CRAWLOSContextSetAuth("admin", ["user", "admin"]):
        handle = await CRAWLOS.start_workflow_async(workflow)

    await handle.get_result()

    # Recover the workflow, verify roles are set right
    set_workflow_status(crawlos._sys_db, handle.workflow_id, "PENDING")
    recovery_handles = CRAWLOS._recover_pending_workflows()
    assert len(recovery_handles) == 1
    recovery_handle = recovery_handles[0]
    assert recovery_handle.get_result() is None


def test_roles_denied_start_workflow(crawlos: CRAWLOS) -> None:
    # A workflow whose persisted auth context does not satisfy its required roles
    # must finalize as ERROR, not stay stuck PENDING (issue #743).
    @CRAWLOS.required_roles(["admin"])
    @CRAWLOS.workflow()
    def workflow() -> None:
        return None

    with CRAWLOSContextSetAuth("bob", ["reader"]):
        handle = CRAWLOS.start_workflow(workflow)

    with pytest.raises(CRAWLOSNotAuthorizedError):
        handle.get_result()

    status = CRAWLOS.get_workflow_status(handle.workflow_id)
    assert status is not None
    assert status.status == WorkflowStatusString.ERROR.value


def test_roles_denied_queue(crawlos: CRAWLOS) -> None:
    # The dequeue path must also finalize a role-denied workflow as ERROR rather
    # than leaving it PENDING to be redequeued forever (issue #743).
    queue = CRAWLOS.register_queue("test_roles_denied_queue")

    @CRAWLOS.required_roles(["admin"])
    @CRAWLOS.workflow()
    def workflow() -> None:
        return None

    with CRAWLOSContextSetAuth("bob", ["reader"]):
        handle = queue.enqueue(workflow)

    with pytest.raises(CRAWLOSNotAuthorizedError):
        handle.get_result()

    status = CRAWLOS.get_workflow_status(handle.workflow_id)
    assert status is not None
    assert status.status == WorkflowStatusString.ERROR.value


def test_roles_denied_queue_no_auth_context(crawlos: CRAWLOS) -> None:
    # A role-gated workflow enqueued with no auth context at all (e.g. a SQL
    # enqueue that never set authenticated_roles) must finalize as ERROR rather
    # than stay PENDING (issue #743). Exercises the other raise branch in
    # check_required_roles (no authentication information).
    queue = CRAWLOS.register_queue("test_roles_denied_queue_no_auth_context")

    @CRAWLOS.required_roles(["admin"])
    @CRAWLOS.workflow()
    def workflow() -> None:
        return None

    handle = queue.enqueue(workflow)

    with pytest.raises(CRAWLOSNotAuthorizedError):
        handle.get_result()

    status = CRAWLOS.get_workflow_status(handle.workflow_id)
    assert status is not None
    assert status.status == WorkflowStatusString.ERROR.value


def test_roles_denied_recovery(crawlos: CRAWLOS) -> None:
    # A role-denied workflow that is recovered must finalize as ERROR instead of
    # bouncing back to PENDING on every recovery attempt (issue #743).
    @CRAWLOS.required_roles(["admin"])
    @CRAWLOS.workflow()
    def workflow() -> None:
        return None

    with CRAWLOSContextSetAuth("bob", ["reader"]):
        handle = CRAWLOS.start_workflow(workflow)
    with pytest.raises(CRAWLOSNotAuthorizedError):
        handle.get_result()

    # Reset to PENDING and recover; the role check should fail it again to ERROR.
    set_workflow_status(crawlos._sys_db, handle.workflow_id, "PENDING")
    recovery_handles = CRAWLOS._recover_pending_workflows()
    assert len(recovery_handles) == 1
    with pytest.raises(CRAWLOSNotAuthorizedError):
        recovery_handles[0].get_result()

    status = retry_until_success(
        lambda: _require_terminal(crawlos, handle.workflow_id), interval=0.2
    )
    assert status == WorkflowStatusString.ERROR.value


def _require_terminal(crawlos: CRAWLOS, workflow_id: str) -> str:
    status = CRAWLOS.get_workflow_status(workflow_id)
    assert status is not None
    assert status.status in (
        WorkflowStatusString.SUCCESS.value,
        WorkflowStatusString.ERROR.value,
    )
    return status.status


def test_roles_denied_queue_recovery(crawlos: CRAWLOS) -> None:
    # The QUEUE + RECOVERY combination (issue #743): when a role-denied queued
    # workflow is recovered, _recover_workflow takes the queue branch -- it
    # returns the row to the queue instead of running it directly. The queue must
    # then re-dispatch it and the dequeue path must finalize it as ERROR, rather
    # than bouncing it back to PENDING and redequeueing it forever.
    queue = CRAWLOS.register_queue("test_roles_denied_queue_recovery")

    @CRAWLOS.required_roles(["admin"])
    @CRAWLOS.workflow()
    def workflow() -> None:
        return None

    with CRAWLOSContextSetAuth("bob", ["reader"]):
        handle = queue.enqueue(workflow)
    with pytest.raises(CRAWLOSNotAuthorizedError):
        handle.get_result()

    # Reset to PENDING (queue_name is preserved) and recover. Because the row is
    # queued, recovery returns it to the queue rather than executing it directly.
    set_workflow_status(crawlos._sys_db, handle.workflow_id, "PENDING")
    recovery_handles = CRAWLOS._recover_pending_workflows()
    assert len(recovery_handles) == 1
    with pytest.raises(CRAWLOSNotAuthorizedError):
        recovery_handles[0].get_result()

    status = retry_until_success(
        lambda: _require_terminal(crawlos, handle.workflow_id), interval=0.2
    )
    assert status == WorkflowStatusString.ERROR.value


@pytest.mark.asyncio
async def test_roles_denied_async(crawlos: CRAWLOS) -> None:
    # Same as test_roles_denied_start_workflow, for the async execution path.
    @CRAWLOS.required_roles(["admin"])
    @CRAWLOS.workflow()
    async def workflow() -> None:
        return None

    with CRAWLOSContextSetAuth("bob", ["reader"]):
        handle = await CRAWLOS.start_workflow_async(workflow)

    with pytest.raises(CRAWLOSNotAuthorizedError):
        await handle.get_result()

    status = await CRAWLOS.get_workflow_status_async(handle.workflow_id)
    assert status is not None
    assert status.status == WorkflowStatusString.ERROR.value


# This does not test CRAWLOS at all
# (It's just a hard-earned example of how you can unit test your spans)
def test_role_tracing() -> None:
    # Set up a simple in-memory span exporter for testing
    exporter = InMemorySpanExporter()
    span_processor = SimpleSpanProcessor(exporter)
    provider = tracesdk.TracerProvider()
    provider.add_span_processor(span_processor)

    def function_to_trace() -> None:
        with provider.get_tracer(__name__).start_as_current_span(  # pyright: ignore
            "test-span"
        ) as span:
            span.set_attribute("testattribute", "value")

    # Clear any existing spans
    exporter.clear()

    # Run the function that generates the trace spans
    function_to_trace()

    # Get the spans that were recorded
    spans = exporter.get_finished_spans()

    # Assert that we have exactly one span
    assert len(spans) == 1

    # Inspect the span and its attributes
    span = spans[0]
    assert span.name == "test-span"
    assert span.attributes is not None
    assert span.attributes["testattribute"] == "value"
