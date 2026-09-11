import pytest

# Public API
from crawlos import CRAWLOS, CRAWLOSContextSetAuth
from crawlos._error import CRAWLOSNotAuthorizedError
from crawlos._sys_db import WorkflowStatusString
from tests.conftest import retry_until_success, set_workflow_status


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

    assert handle.get_status().authenticated_user == "admin"
    assert [w.workflow_id for w in CRAWLOS.list_workflows(user="admin")] == [
        handle.workflow_id
    ]
    assert CRAWLOS.list_workflows(user="notadmin") == []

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
