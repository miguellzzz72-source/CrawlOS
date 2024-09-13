from typing import Awaitable, Callable, List, Optional, Tuple

import jwt
import pytest
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.security import OAuth2PasswordBearer
from fastapi.testclient import TestClient

# For tracing test
from opentelemetry.sdk import trace as tracesdk

# from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

# Public API
from crawlos import CRAWLOS, CRAWLOSContextEnsure

# Private API because this is a unit test
from crawlos.context import assert_current_crawlos_context
from crawlos.error import CRAWLOSDuplicateWorkflowEventError, CRAWLOSNotAuthorizedError
from crawlos.system_database import GetWorkflowsInput
from crawlos.tracer import crawlos_tracer


@pytest.mark.order(1)
def test_simple_endpoint(crawlos_fastapi: Tuple[CRAWLOS, FastAPI]) -> None:
    # Set up a simple in-memory span exporter for testing
    exporter = InMemorySpanExporter()
    span_processor = SimpleSpanProcessor(exporter)
    provider = tracesdk.TracerProvider()
    provider.add_span_processor(span_processor)
    crawlos_tracer.set_provider(provider)

    crawlos, app = crawlos_fastapi

    @app.middleware("http")
    async def authMiddleware(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        with CRAWLOSContextEnsure():
            prev_user = CRAWLOS.authenticated_user
            prev_roles = CRAWLOS.authenticated_roles
            CRAWLOS.set_authentication("user1", ["user", "engineer"])
            try:
                response = await call_next(request)
                return response
            finally:
                CRAWLOS.set_authentication(prev_user, prev_roles)

    @app.get("/crawloserror")
    def test_crawlos_error() -> None:
        raise CRAWLOSNotAuthorizedError("test")

    @app.get("/crawlosinternalerror")
    def test_crawlos_error_internal() -> None:
        raise CRAWLOSDuplicateWorkflowEventError("nosuchwf", "test")

    @app.get("/open/{var1}")
    @CRAWLOS.required_roles([])
    @CRAWLOS.workflow()
    def test_open_endpoint(var1: str) -> str:
        result = var1
        ctx = assert_current_crawlos_context()
        return result

    @app.get("/user/{var1}")
    @CRAWLOS.required_roles(["user"])
    @CRAWLOS.workflow()
    def test_user_endpoint(var1: str) -> str:
        result = var1
        ctx = assert_current_crawlos_context()
        assert ctx.assumed_role == "user"
        return result

    @app.get("/engineer/{var1}")
    @CRAWLOS.required_roles(["engineer"])
    @CRAWLOS.workflow()
    def test_engineer_endpoint(var1: str) -> str:
        result = var1
        ctx = assert_current_crawlos_context()
        assert ctx.assumed_role == "engineer"
        return result

    @app.get("/admin/{var1}")
    @CRAWLOS.required_roles(["admin"])
    @CRAWLOS.workflow()
    def test_admin_endpoint(var1: str) -> str:
        result = var1
        ctx = assert_current_crawlos_context()
        assert ctx.assumed_role == "admin"
        return result

    @CRAWLOS.required_roles(["admin"])
    @CRAWLOS.workflow()
    def test_admin_endpoint_nh(var1: str) -> str:
        result = var1
        ctx = assert_current_crawlos_context()
        assert ctx.assumed_role == "admin"
        return result

    @app.get("/adminalt/{var1}")
    def test_admin_handler(var1: str) -> str:
        return test_admin_endpoint_nh(var1)

    @app.get("/error")
    def test_error() -> None:
        raise HTTPException(status_code=401)

    client = TestClient(app)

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
    assert span.name == "test_user_endpoint"
    assert span.parent is not None
    assert span.parent.span_id == spans[1].context.span_id
    assert span.attributes is not None
    assert span.attributes["authenticatedUser"] == "user1"
    assert span.attributes["authenticatedUserAssumedRole"] == "user"
    assert span.attributes["authenticatedUserRoles"] == '["user", "engineer"]'

    # Verify that there is one workflow for this user.
    crawlos._sys_db.wait_for_buffer_flush()
    gwi = GetWorkflowsInput()
    gwi.authenticated_user = "user1"
    wfl = crawlos._sys_db.get_workflows(gwi)
    assert len(wfl.workflow_uuids) == 1
    wfs = CRAWLOS.get_workflow_status(wfl.workflow_uuids[0])
    assert wfs
    assert wfs.assumed_role == "user"
    assert wfs.authenticated_user == "user1"
    assert wfs.authenticated_roles == ["user", "engineer"]

    # Make sure predicate is actually applied
    gwi.authenticated_user = "user2"
    wfl = crawlos._sys_db.get_workflows(gwi)
    assert len(wfl.workflow_uuids) == 0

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
        == '{"message":"Function test_admin_endpoint has required roles, but user is not authenticated for any of them","crawlos_error_code":"8","crawlos_error":"CRAWLOSNotAuthorizedError"}'
    )


@pytest.mark.order(2)
def test_jwt_endpoint(crawlos_fastapi: Tuple[CRAWLOS, FastAPI]) -> None:
    crawlos, app = crawlos_fastapi

    JWT_SECRET = "dbsecret"
    JWT_ALG = "HS256"

    class TokenData:
        def __init__(self) -> None:
            self.username: str = ""
            self.roles: List[str] = []

    def decode_jwt(token: str) -> TokenData:
        try:
            payload = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALG])
            username: str = payload.get("sub")
            roles: List[str] = payload.get("roles", [])
            if username is None or not len(username):
                raise HTTPException(
                    status_code=401,
                    detail="Could not validate credentials",
                    headers={"WWW-Authenticate": "Bearer"},
                )
            td = TokenData()
            td.username = username
            td.roles = roles
            return td
        except jwt.PyJWTError:
            raise HTTPException(
                status_code=401,
                detail="Could not validate credentials",
                headers={"WWW-Authenticate": "Bearer"},
            )

    def create_jwt_token(username: str, roles: List[str]) -> str:
        to_encode = {"sub": username, "roles": roles}
        encoded_jwt = jwt.encode(to_encode, JWT_SECRET, algorithm=JWT_ALG)
        return encoded_jwt

    oauth2_scheme = OAuth2PasswordBearer(tokenUrl="token")

    @app.middleware("http")
    async def jwtAuthMiddleware(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        user: Optional[str] = None
        roles: Optional[List[str]] = None
        try:
            token = await oauth2_scheme(request)
            if token is not None:
                tdata = decode_jwt(token)
                user = tdata.username
                roles = tdata.roles
        except Exception as e:
            pass

        with CRAWLOSContextEnsure():
            prev_user = CRAWLOS.authenticated_user
            prev_roles = CRAWLOS.authenticated_roles
            CRAWLOS.set_authentication(user, roles)
            try:
                response = await call_next(request)
                return response
            finally:
                CRAWLOS.set_authentication(prev_user, prev_roles)

    @app.get("/open/{var1}")
    @CRAWLOS.required_roles([])
    @CRAWLOS.workflow()
    def test_open_endpoint(var1: str) -> str:
        result = var1
        ctx = assert_current_crawlos_context()
        return result

    @app.get("/user/{var1}")
    @CRAWLOS.required_roles(["user"])
    @CRAWLOS.workflow()
    def test_user_endpoint(var1: str) -> str:
        result = var1
        ctx = assert_current_crawlos_context()
        assert ctx.assumed_role == "user"
        return result

    @app.get("/engineer/{var1}")
    @CRAWLOS.required_roles(["engineer"])
    @CRAWLOS.workflow()
    def test_engineer_endpoint(var1: str) -> str:
        result = var1
        ctx = assert_current_crawlos_context()
        assert ctx.assumed_role == "engineer"
        return result

    @app.get("/admin/{var1}")
    @CRAWLOS.required_roles(["admin"])
    @CRAWLOS.workflow()
    def test_admin_endpoint(var1: str) -> str:
        result = var1
        ctx = assert_current_crawlos_context()
        assert ctx.assumed_role == "admin"
        return result

    client = TestClient(app)

    token = create_jwt_token(username="user1", roles=["user", "engineer"])

    response = client.get("/open/a")
    assert response.status_code == 200
    assert response.text == '"a"'

    response = client.get("/user/b")
    assert response.status_code == 403

    response = client.get("/user/b", headers={"Authorization": f"Bearer {token}"})
    assert response.status_code == 200
    assert response.text == '"b"'

    response = client.get("/engineer/c", headers={"Authorization": f"Bearer {token}"})
    assert response.status_code == 200
    assert response.text == '"c"'

    response = client.get("/admin/d", headers={"Authorization": f"Bearer {token}"})
    assert response.status_code == 403
    assert (
        response.text
        == '{"message":"Function test_admin_endpoint has required roles, but user is not authenticated for any of them","crawlos_error_code":"8","crawlos_error":"CRAWLOSNotAuthorizedError"}'
    )


# This does not test CRAWLOS at all
# (It's just a hard-earned example of how you can unit test your spans)
def test_role_tracing() -> None:
    # Set up a simple in-memory span exporter for testing
    exporter = InMemorySpanExporter()
    span_processor = SimpleSpanProcessor(exporter)
    provider = tracesdk.TracerProvider()
    provider.add_span_processor(span_processor)

    def function_to_trace() -> None:
        with provider.get_tracer(__name__).start_as_current_span("test-span") as span:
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
