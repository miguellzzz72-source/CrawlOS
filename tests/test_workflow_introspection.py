import asyncio
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, List, Tuple

import pytest
import sqlalchemy as sa
from sqlalchemy import event

# Public API
from crawlos import (
    CRAWLOS,
    CRAWLOSClient,
    CRAWLOSConfig,
    SetWorkflowAttributes,
    SetWorkflowID,
    WorkflowStatusString,
)
from crawlos._error import CRAWLOSQueryTimeoutError, CRAWLOSWorkflowConflictIDError
from crawlos._schemas.system_database import SystemSchema
from crawlos._serialization import DefaultSerializer
from crawlos._sys_db import OperationResultInternal, SystemDatabase
from crawlos._utils import GlobalParams

from .conftest import (
    explain_with_index_scans_only,
    postgres_urls,
    retry_until_success,
    set_workflow_status,
)


def test_list_workflow(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def simple_workflow(x: int) -> int:
        return x + 1

    # Run a simple workflow
    wfid = str(uuid.uuid4)
    with SetWorkflowID(wfid):
        assert simple_workflow(1) == 2

    # List the workflow, then test every output
    outputs = CRAWLOS.list_workflows()
    assert len(outputs) == 1
    output = outputs[0]
    assert output.workflow_id == wfid
    assert output.status == "SUCCESS"
    assert output.name == simple_workflow.__qualname__
    assert output.class_name == None
    assert output.config_name == None
    assert output.authenticated_user == None
    assert output.assumed_role == None
    assert output.authenticated_roles == None
    assert output.created_at is not None and output.created_at > 0
    assert output.updated_at is not None and output.updated_at > 0
    assert output.queue_name == None
    assert output.executor_id == GlobalParams.executor_id
    assert output.app_version == CRAWLOS.application_version
    assert output.app_id == ""
    assert output.recovery_attempts == 1
    assert output.workflow_timeout_ms is None
    assert output.workflow_deadline_epoch_ms is None
    assert output.input is not None
    assert output.output is not None

    # Test ignoring input and output
    outputs = CRAWLOS.list_workflows(load_input=False, load_output=False)
    assert len(outputs) == 1
    output = outputs[0]
    assert output.input is None
    assert output.output is None

    # Test searching by status
    outputs = CRAWLOS.list_workflows(status="PENDING")
    assert len(outputs) == 0
    outputs = CRAWLOS.list_workflows(status="SUCCESS")
    assert len(outputs) == 1
    outputs = CRAWLOS.list_workflows(status=["SUCCESS", "PENDING"])
    assert len(outputs) == 1

    # Test searching by workflow name
    outputs = CRAWLOS.list_workflows(name="no")
    assert len(outputs) == 0
    outputs = CRAWLOS.list_workflows(name=simple_workflow.__qualname__)
    assert len(outputs) == 1
    outputs = CRAWLOS.list_workflows(name=[simple_workflow.__qualname__, "no"])
    assert len(outputs) == 1
    outputs = CRAWLOS.list_workflows(name=["no", "also_no"])
    assert len(outputs) == 0

    # Test searching by workflow ID
    outputs = CRAWLOS.list_workflows(workflow_ids=["no"])
    assert len(outputs) == 0
    outputs = CRAWLOS.list_workflows(workflow_ids=[wfid, "no"])
    assert len(outputs) == 1

    # Test searching by application version
    outputs = CRAWLOS.list_workflows(app_version="no")
    assert len(outputs) == 0
    outputs = CRAWLOS.list_workflows(app_version=CRAWLOS.application_version)
    assert len(outputs) == 1
    outputs = CRAWLOS.list_workflows(app_version=[CRAWLOS.application_version, "no"])
    assert len(outputs) == 1
    outputs = CRAWLOS.list_workflows(app_version=["no", "also_no"])
    assert len(outputs) == 0

    # Test searching by executor ID
    outputs = CRAWLOS.list_workflows(executor_id="nonexistent_executor")
    assert len(outputs) == 0
    outputs = CRAWLOS.list_workflows(executor_id=GlobalParams.executor_id)
    assert len(outputs) == 1
    outputs = CRAWLOS.list_workflows(executor_id=[GlobalParams.executor_id, "no"])
    assert len(outputs) == 1
    outputs = CRAWLOS.list_workflows(executor_id=["no", "also_no"])
    assert len(outputs) == 0


def test_list_workflow_error(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def simple_workflow(x: int) -> int:
        raise Exception(f"Test error: {x}")

    # Run a simple workflow
    wfid = str(uuid.uuid4)
    with SetWorkflowID(wfid):
        with pytest.raises(Exception) as exc_info:
            simple_workflow(1)
        assert str(exc_info.value) == "Test error: 1"

    # List the workflow, then test every output
    outputs = CRAWLOS.list_workflows()
    assert len(outputs) == 1
    output = outputs[0]
    assert output.workflow_id == wfid
    assert output.status == "ERROR"
    assert output.name == simple_workflow.__qualname__
    assert output.class_name == None
    assert output.config_name == None
    assert output.authenticated_user == None
    assert output.assumed_role == None
    assert output.authenticated_roles == None
    assert output.created_at is not None and output.created_at > 0
    assert output.updated_at is not None and output.updated_at > 0
    assert output.queue_name == None
    assert output.executor_id == GlobalParams.executor_id
    assert output.app_version == CRAWLOS.application_version
    assert output.app_id == ""
    assert output.recovery_attempts == 1
    assert output.workflow_timeout_ms is None
    assert output.workflow_deadline_epoch_ms is None
    assert output.input is not None
    assert output.output is None
    assert output.error is not None
    assert isinstance(output.error, Exception)

    # Test ignoring input and output
    outputs = CRAWLOS.list_workflows(load_input=False, load_output=False)
    assert len(outputs) == 1
    output = outputs[0]
    assert output.input is None
    assert output.output is None
    assert output.error is None

    # Test searching by status
    outputs = CRAWLOS.list_workflows(status="PENDING")
    assert len(outputs) == 0
    outputs = CRAWLOS.list_workflows(status="ERROR")
    assert len(outputs) == 1
    outputs = CRAWLOS.list_workflows(status=["ERROR", "PENDING"])
    assert len(outputs) == 1


def test_list_workflow_limit(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def simple_workflow() -> None:
        return

    num_workflows = 5
    for i in range(num_workflows):
        with SetWorkflowID(str(i)):
            simple_workflow()

    # Test all workflows appear
    outputs = CRAWLOS.list_workflows()
    assert len(outputs) == num_workflows
    for i, output in enumerate(outputs):
        assert output.workflow_id == str(i)

    # Test sort_desc inverts the order:
    outputs = CRAWLOS.list_workflows(sort_desc=True)
    for i, output in enumerate(outputs):
        assert output.workflow_id == str(num_workflows - i - 1)

    # Test LIMIT 2 returns the first two
    outputs = CRAWLOS.list_workflows(limit=2)
    assert len(outputs) == 2
    for i, output in enumerate(outputs):
        assert output.workflow_id == str(i)

    # Test LIMIT 2 OFFSET 2 returns the third and fourth
    outputs = CRAWLOS.list_workflows(limit=2, offset=2)
    assert len(outputs) == 2
    for i, output in enumerate(outputs):
        assert output.workflow_id == str(i + 2)

    # Test OFFSET 4 returns only the fifth entry
    outputs = CRAWLOS.list_workflows(offset=num_workflows - 1)
    assert len(outputs) == 1
    for i, output in enumerate(outputs):
        assert output.workflow_id == str(i + 4)


def test_list_workflow_start_end_times(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def simple_workflow() -> None:
        print("Executed Simple workflow")
        return

    now = datetime.now()
    starttime = (now - timedelta(seconds=20)).isoformat()
    simple_workflow()
    endtime = datetime.now().isoformat()

    output = CRAWLOS.list_workflows(start_time=starttime, end_time=endtime)
    assert len(output) == 1, f"Expected list length to be 1, but got {len(output)}"

    newstarttime = (now - timedelta(seconds=30)).isoformat()
    newendtime = starttime

    output = CRAWLOS.list_workflows(
        start_time=newstarttime,
        end_time=newendtime,
    )
    assert len(output) == 0, f"Expected list length to be 0, but got {len(output)}"


def test_list_workflow_prefix(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def simple_workflow() -> None:
        print("Executed Simple workflow")
        return

    with SetWorkflowID("test1"):
        simple_workflow()
    with SetWorkflowID("test_"):
        simple_workflow()

    output = CRAWLOS.list_workflows(workflow_id_prefix="invalid")
    assert len(output) == 0
    output = CRAWLOS.list_workflows(workflow_id_prefix="test")
    assert len(output) == 2
    output = CRAWLOS.list_workflows(workflow_id_prefix="test_")
    assert len(output) == 1
    output = CRAWLOS.list_workflows(workflow_id_prefix="test1")
    assert len(output) == 1
    output = CRAWLOS.list_workflows(workflow_id_prefix=["test1", "test_"])
    assert len(output) == 2
    output = CRAWLOS.list_workflows(workflow_id_prefix=["test1", "invalid"])
    assert len(output) == 1
    output = CRAWLOS.list_workflows(workflow_id_prefix=["invalid", "also_invalid"])
    assert len(output) == 0


def test_list_workflow_completed_at(
    crawlos: CRAWLOS, skip_with_sqlite_imprecise_time: None
) -> None:
    release = threading.Event()

    @CRAWLOS.workflow()
    def simple_workflow() -> None:
        return

    @CRAWLOS.workflow()
    def failing_workflow() -> None:
        raise RuntimeError("boom")

    @CRAWLOS.workflow()
    def pending_workflow() -> None:
        release.wait()

    # Successful workflow gets completed_at set.
    before_success = datetime.now().isoformat()
    simple_workflow()
    after_success = datetime.now().isoformat()

    [success_status] = CRAWLOS.list_workflows(name=simple_workflow.__qualname__)
    assert success_status.status == "SUCCESS"
    assert success_status.completed_at is not None
    assert success_status.completed_at >= success_status.created_at  # type: ignore[operator]

    # Errored workflow gets completed_at set.
    with pytest.raises(RuntimeError):
        failing_workflow()
    [error_status] = CRAWLOS.list_workflows(name=failing_workflow.__qualname__)
    assert error_status.status == "ERROR"
    assert error_status.completed_at is not None

    # Cancelled workflow gets completed_at set; resumed workflow clears it.
    cancel_id = str(uuid.uuid4())
    with SetWorkflowID(cancel_id):
        CRAWLOS.start_workflow(pending_workflow)
    CRAWLOS.cancel_workflow(cancel_id)
    cancelled = CRAWLOS.get_workflow_status(cancel_id)
    assert cancelled is not None
    assert cancelled.status == "CANCELLED"
    assert cancelled.completed_at is not None

    resumed_handle = CRAWLOS.resume_workflow(cancel_id)
    resumed = CRAWLOS.get_workflow_status(cancel_id)
    assert resumed is not None
    assert resumed.completed_at is None

    # completed_before/completed_after only match terminal workflows in range.
    in_range = CRAWLOS.list_workflows(
        completed_after=before_success, completed_before=after_success
    )
    ids_in_range = {w.workflow_id for w in in_range}
    assert success_status.workflow_id in ids_in_range
    # The error and the resumed-pending workflows complete outside this window.
    assert error_status.workflow_id not in ids_in_range
    assert cancel_id not in ids_in_range

    # completed_after alone excludes never-completed workflows.
    only_completed = CRAWLOS.list_workflows(completed_after=before_success)
    completed_ids = {w.workflow_id for w in only_completed}
    assert success_status.workflow_id in completed_ids
    assert error_status.workflow_id in completed_ids
    assert cancel_id not in completed_ids

    # A window before any work happened matches nothing.
    far_past = (datetime.now() - timedelta(days=1)).isoformat()
    none_yet = CRAWLOS.list_workflows(completed_before=far_past)
    assert len(none_yet) == 0

    # Release the resumed workflow and wait for it to finish.
    release.set()
    resumed_handle.get_result()


def test_list_workflow_end_times_positive(
    crawlos: CRAWLOS, skip_with_sqlite_imprecise_time: None
) -> None:
    @CRAWLOS.workflow()
    def simple_workflow() -> None:
        print("Executed Simple workflow")
        return

    now = datetime.now()

    time_0 = (now - timedelta(seconds=40)).isoformat()
    time_1 = (now - timedelta(seconds=20)).isoformat()
    simple_workflow()
    time_2 = datetime.now().isoformat()
    # created_at is ms-granular, so keep the second workflow out of time_2's millisecond.
    time.sleep(0.01)
    simple_workflow()
    time_3 = datetime.now().isoformat()

    output = CRAWLOS.list_workflows(start_time=time_0, end_time=time_1)
    assert len(output) == 0, f"Expected list length to be 0, but got {len(output)}"

    output = CRAWLOS.list_workflows(start_time=time_1, end_time=time_2)
    assert len(output) == 1, f"Expected list length to be 1, but got {len(output)}"

    output = CRAWLOS.list_workflows(
        start_time=time_1,
        end_time=time_3,
    )
    assert len(output) == 2, f"Expected list length to be 2, but got {len(output)}"


def test_get_workflow(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def simple_workflow() -> None:
        print("Executed Simple workflow")
        return

    simple_workflow()
    output = CRAWLOS.list_workflows()
    assert len(output) == 1, f"Expected list length to be 1, but got {len(output)}"

    assert output[0] != None, "Expected output to be not None"

    wfUuid = output[0].workflow_id

    info = CRAWLOS.get_workflow_status(wfUuid)
    assert info is not None, "Expected output to be not None"

    if info is not None:
        assert info.workflow_id == wfUuid, f"Expected workflow_uuid to be {wfUuid}"


def test_queued_workflows(crawlos: CRAWLOS, skip_with_sqlite_imprecise_time: None) -> None:
    queued_steps = 5
    step_events = [threading.Event() for _ in range(queued_steps)]
    event = threading.Event()
    CRAWLOS.register_queue("test_queue")

    @CRAWLOS.workflow()
    def test_workflow() -> list[int]:
        handles = []
        for i in range(queued_steps):
            h = CRAWLOS.enqueue_workflow("test_queue", blocking_step, i)
            handles.append(h)
        return [h.get_result() for h in handles]

    @CRAWLOS.step()
    def blocking_step(i: int) -> int:
        step_events[i].set()
        event.wait()
        return i

    # The workflow enqueues blocking steps, wait for all to start
    handle = CRAWLOS.start_workflow(test_workflow)
    for e in step_events:
        e.wait()

    # Verify all blocking steps are enqueued and have the right data
    workflows = CRAWLOS.list_queued_workflows()
    assert len(workflows) == queued_steps
    for i, workflow in enumerate(workflows):
        assert workflow.status == WorkflowStatusString.PENDING.value
        assert workflow.queue_name == "test_queue"
        assert workflow.input is not None
        # Verify oldest queue entries appear first
        assert workflow.input["args"][0] == i
        assert workflow.output is None
        assert workflow.error is None
        assert "blocking_step" in workflow.name
        assert workflow.executor_id == GlobalParams.executor_id
        assert workflow.app_version == CRAWLOS.application_version
        assert workflow.created_at is not None and workflow.created_at > 0
        assert workflow.updated_at is not None and workflow.updated_at > 0
        assert workflow.recovery_attempts == 1
        assert workflow.workflow_timeout_ms is None
        assert workflow.workflow_deadline_epoch_ms is None

    # Test ignoring input
    workflows = CRAWLOS.list_queued_workflows(load_input=False)
    assert len(workflows) == queued_steps
    for workflow in workflows:
        assert workflow.input is None

    # Test sort_desc inverts the order
    workflows = CRAWLOS.list_queued_workflows(sort_desc=True)
    assert len(workflows) == queued_steps
    for i, workflow in enumerate(workflows):
        # Verify newest queue entries appear first
        assert workflow.input is not None
        assert workflow.input["args"][0] == queued_steps - i - 1

    # Verify list_workflows also properly lists the blocking steps
    workflows = CRAWLOS.list_workflows()
    assert len(workflows) == queued_steps + 1
    for i, workflow in enumerate(workflows[1:]):
        assert workflow.status == WorkflowStatusString.PENDING.value
        assert workflow.queue_name == "test_queue"
        assert workflow.input is not None
        # Verify oldest queue entries appear first
        assert workflow.input["args"][0] == i
        assert workflow.output is None
        assert workflow.error is None
        assert "blocking_step" in workflow.name
        assert workflow.executor_id == GlobalParams.executor_id
        assert workflow.app_version == CRAWLOS.application_version
        assert workflow.created_at is not None and workflow.created_at > 0
        assert workflow.updated_at is not None and workflow.updated_at > 0
        assert workflow.recovery_attempts == 1

    # Test every filter
    workflows = CRAWLOS.list_queued_workflows(status=WorkflowStatusString.PENDING.value)
    assert len(workflows) == queued_steps
    workflows = CRAWLOS.list_queued_workflows(status=WorkflowStatusString.ENQUEUED.value)
    assert len(workflows) == 0
    workflows = CRAWLOS.list_queued_workflows(status=["ENQUEUED", "PENDING"])
    assert len(workflows) == queued_steps
    workflows = CRAWLOS.list_workflows(queue_name="test_queue")
    assert len(workflows) == queued_steps
    workflows = CRAWLOS.list_queued_workflows(queue_name="test_queue")
    assert len(workflows) == queued_steps
    workflows = CRAWLOS.list_queued_workflows(queue_name="no")
    assert len(workflows) == 0
    workflows = CRAWLOS.list_queued_workflows(queue_name=["test_queue", "no"])
    assert len(workflows) == queued_steps
    workflows = CRAWLOS.list_queued_workflows(queue_name=["no", "also_no"])
    assert len(workflows) == 0
    workflows = CRAWLOS.list_queued_workflows(name=f"<temp>.{blocking_step.__qualname__}")
    assert len(workflows) == queued_steps
    workflows = CRAWLOS.list_queued_workflows(name="no")
    assert len(workflows) == 0
    workflows = CRAWLOS.list_queued_workflows(
        name=[f"<temp>.{blocking_step.__qualname__}", "no"]
    )
    assert len(workflows) == queued_steps
    workflows = CRAWLOS.list_queued_workflows(name=["no", "also_no"])
    assert len(workflows) == 0
    now = datetime.now(timezone.utc)
    start_time = (now - timedelta(seconds=10)).isoformat()
    end_time = (now + timedelta(seconds=10)).isoformat()
    workflows = CRAWLOS.list_queued_workflows(start_time=start_time, end_time=end_time)
    assert len(workflows) == queued_steps
    workflows = CRAWLOS.list_queued_workflows(
        start_time=now.isoformat(), end_time=end_time
    )
    assert len(workflows) == 0
    workflows = CRAWLOS.list_queued_workflows(limit=2)
    assert len(workflows) == 2
    workflows = CRAWLOS.list_queued_workflows(limit=2, offset=2)
    assert len(workflows) == 2
    workflows = CRAWLOS.list_queued_workflows(offset=queued_steps - 1)
    assert len(workflows) == 1
    workflows = CRAWLOS.list_queued_workflows(executor_id="nonexistent_executor")
    assert len(workflows) == 0
    workflows = CRAWLOS.list_queued_workflows(executor_id=GlobalParams.executor_id)
    assert len(workflows) == queued_steps
    workflows = CRAWLOS.list_queued_workflows(executor_id=[GlobalParams.executor_id, "no"])
    assert len(workflows) == queued_steps
    workflows = CRAWLOS.list_queued_workflows(executor_id=["no", "also_no"])
    assert len(workflows) == 0

    # Confirm the workflow finishes and nothing is enqueued afterwards
    event.set()
    assert handle.get_result() == [0, 1, 2, 3, 4]
    workflows = CRAWLOS.list_queued_workflows()
    assert len(workflows) == 0
    workflows = CRAWLOS.list_queued_workflows(status="SUCCESS")
    assert len(workflows) == queued_steps

    # Test the steps are listed properly
    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    assert len(steps) == queued_steps * 2
    for i in range(queued_steps):
        # Check the enqueues
        assert steps[i]["function_id"] == i + 1
        assert steps[i]["function_name"] == f"<temp>.{blocking_step.__qualname__}"
        assert steps[i]["child_workflow_id"] is not None
        assert steps[i]["output"] is None
        assert steps[i]["error"] is None
        # Check the get_results
        assert steps[i + queued_steps]["function_id"] == queued_steps + i + 1
        assert steps[i + queued_steps]["function_name"] == "CRAWLOS.getResult"
        assert steps[i + queued_steps]["child_workflow_id"] is not None
        assert steps[i + queued_steps]["output"] == i
        assert steps[i + queued_steps]["error"] is None

    child_workflows = CRAWLOS.list_workflows(name=f"<temp>.{blocking_step.__qualname__}")
    assert (len(child_workflows)) == queued_steps
    for i, c in enumerate(child_workflows):
        steps = CRAWLOS.list_workflow_steps(c.workflow_id)
        assert len(steps) == 1
        assert steps[0]["function_id"] == 1
        assert steps[0]["function_name"] == blocking_step.__qualname__
        assert steps[0]["child_workflow_id"] is None
        assert steps[0]["output"] == i
        assert steps[0]["error"] is None


def test_list_2steps_sleep(crawlos: CRAWLOS) -> None:

    @CRAWLOS.workflow()
    def simple_workflow() -> None:
        stepOne()
        stepTwo()
        CRAWLOS.sleep(1)
        return

    @CRAWLOS.step()
    def stepOne() -> None:
        return

    @CRAWLOS.step()
    def stepTwo() -> None:
        return

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        simple_workflow()

    wfsteps = CRAWLOS.list_workflow_steps(wfid)
    assert len(wfsteps) == 3
    assert wfsteps[0]["function_name"] == stepOne.__qualname__
    assert wfsteps[1]["function_name"] == stepTwo.__qualname__
    assert wfsteps[2]["function_name"] == "CRAWLOS.sleep"


def test_list_workflow_steps_limit(crawlos: CRAWLOS) -> None:

    @CRAWLOS.step()
    def step_a() -> str:
        return "a"

    @CRAWLOS.step()
    def step_b() -> str:
        return "b"

    @CRAWLOS.step()
    def step_c() -> str:
        return "c"

    @CRAWLOS.workflow()
    def multi_step_workflow() -> None:
        step_a()
        step_b()
        step_c()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        multi_step_workflow()

    # All steps returned without pagination
    all_steps = CRAWLOS.list_workflow_steps(wfid)
    assert len(all_steps) == 3

    # Test LIMIT 2 returns the first two steps
    steps = CRAWLOS.list_workflow_steps(wfid, limit=2)
    assert len(steps) == 2
    assert steps[0]["function_name"] == step_a.__qualname__
    assert steps[1]["function_name"] == step_b.__qualname__

    # Test LIMIT 2 OFFSET 1 returns the second and third steps
    steps = CRAWLOS.list_workflow_steps(wfid, limit=2, offset=1)
    assert len(steps) == 2
    assert steps[0]["function_name"] == step_b.__qualname__
    assert steps[1]["function_name"] == step_c.__qualname__

    # Test OFFSET 2 returns only the last step
    steps = CRAWLOS.list_workflow_steps(wfid, offset=2)
    assert len(steps) == 1
    assert steps[0]["function_name"] == step_c.__qualname__


def test_list_workflow_steps_load_output(crawlos: CRAWLOS) -> None:

    @CRAWLOS.step()
    def step_a() -> str:
        return "a"

    @CRAWLOS.workflow()
    def output_workflow() -> None:
        step_a()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        output_workflow()

    # By default outputs are loaded
    steps = CRAWLOS.list_workflow_steps(wfid)
    assert len(steps) == 1
    assert steps[0]["output"] == "a"
    assert steps[0]["error"] is None

    # load_output=False skips deserializing outputs
    steps = CRAWLOS.list_workflow_steps(wfid, load_output=False)
    assert len(steps) == 1
    assert steps[0]["function_name"] == step_a.__qualname__
    assert steps[0]["output"] is None
    assert steps[0]["error"] is None


@pytest.mark.asyncio
async def test_list_workflow_steps_load_output_async(crawlos: CRAWLOS) -> None:

    @CRAWLOS.step()
    async def step_a() -> str:
        return "a"

    @CRAWLOS.workflow()
    async def output_workflow() -> None:
        await step_a()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        await output_workflow()

    # By default outputs are loaded
    steps = await CRAWLOS.list_workflow_steps_async(wfid)
    assert len(steps) == 1
    assert steps[0]["output"] == "a"
    assert steps[0]["error"] is None

    # load_output=False skips deserializing outputs
    steps = await CRAWLOS.list_workflow_steps_async(wfid, load_output=False)
    assert len(steps) == 1
    assert steps[0]["function_name"] == step_a.__qualname__
    assert steps[0]["output"] is None
    assert steps[0]["error"] is None


def test_send_recv(crawlos: CRAWLOS) -> None:

    @CRAWLOS.workflow()
    def send_workflow(target: str) -> None:
        CRAWLOS.send(target, "Hello, World!")
        return

    @CRAWLOS.workflow()
    def recv_workflow() -> str:
        return str(CRAWLOS.recv(timeout_seconds=1))

    wfid_r = str(uuid.uuid4())
    with SetWorkflowID(wfid_r):
        recv_workflow()

    wfid_s = str(uuid.uuid4())
    with SetWorkflowID(wfid_s):
        send_workflow(wfid_r)

    wfsteps_send = CRAWLOS.list_workflow_steps(wfid_s)
    assert len(wfsteps_send) == 1
    assert wfsteps_send[0]["function_name"] == "CRAWLOS.send"

    wfsteps_recv = CRAWLOS.list_workflow_steps(wfid_r)
    assert len(wfsteps_recv) == 2
    assert wfsteps_recv[1]["function_name"] == "CRAWLOS.sleep"
    assert wfsteps_recv[0]["function_name"] == "CRAWLOS.recv"


def test_set_get_event(crawlos: CRAWLOS) -> None:
    value = "Hello, World!"

    @CRAWLOS.workflow()
    def set_get_workflow() -> Any:
        CRAWLOS.set_event("key", value)
        stepOne()
        CRAWLOS.get_event("fake_id", "fake_value", 0)
        workflow_id = CRAWLOS.workflow_id
        assert workflow_id is not None
        return CRAWLOS.get_event(workflow_id, "key", 1)

    @CRAWLOS.step()
    def stepOne() -> None:
        return

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert set_get_workflow() == value

    wfsteps = CRAWLOS.list_workflow_steps(wfid)
    assert len(wfsteps) == 6
    assert wfsteps[0]["function_name"] == "CRAWLOS.setEvent"
    assert wfsteps[1]["function_name"] == stepOne.__qualname__
    assert wfsteps[2]["function_name"] == "CRAWLOS.getEvent"
    assert wfsteps[2]["child_workflow_id"] == None
    assert wfsteps[2]["output"] == None
    assert wfsteps[2]["error"] == None
    assert wfsteps[3]["function_name"] == "CRAWLOS.sleep"
    assert wfsteps[4]["function_name"] == "CRAWLOS.getEvent"
    assert wfsteps[4]["child_workflow_id"] == None
    assert wfsteps[4]["output"] == value
    assert wfsteps[4]["error"] == None
    assert wfsteps[5]["function_name"] == "CRAWLOS.sleep"


def test_callchild_first_sync(crawlos: CRAWLOS) -> None:

    @CRAWLOS.workflow()
    def parentWorkflow() -> str:
        child_id = child_workflow()
        stepOne()
        stepTwo()
        return child_id

    @CRAWLOS.step()
    def stepOne() -> None:
        return

    @CRAWLOS.step()
    def stepTwo() -> None:
        return

    @CRAWLOS.workflow()
    def child_workflow() -> str:
        workflow_id = CRAWLOS.workflow_id
        assert workflow_id is not None
        return workflow_id

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        child_id = parentWorkflow()

    wfsteps = CRAWLOS.list_workflow_steps(wfid)
    assert len(wfsteps) == 4
    assert wfsteps[0]["function_name"] == child_workflow.__qualname__
    assert wfsteps[0]["child_workflow_id"] == child_id
    assert wfsteps[0]["output"] == None
    assert wfsteps[0]["error"] == None
    assert wfsteps[1]["function_name"] == "CRAWLOS.getResult"
    assert wfsteps[1]["child_workflow_id"] == child_id
    assert wfsteps[1]["output"] == child_id
    assert wfsteps[1]["error"] == None
    assert wfsteps[2]["function_name"] == stepOne.__qualname__
    assert wfsteps[3]["function_name"] == stepTwo.__qualname__


@pytest.mark.asyncio
async def test_callchild_direct_asyncio(crawlos: CRAWLOS) -> None:

    @CRAWLOS.workflow()
    async def parentWorkflow() -> str:
        child_id = await child_workflow()
        await stepOne()
        await stepTwo()
        return child_id

    @CRAWLOS.step()
    async def stepOne() -> None:
        return

    @CRAWLOS.step()
    async def stepTwo() -> None:
        return

    @CRAWLOS.workflow()
    async def child_workflow() -> str:
        workflow_id = CRAWLOS.workflow_id
        assert workflow_id is not None
        return workflow_id

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        child_id = await parentWorkflow()

    wfsteps = await CRAWLOS.list_workflow_steps_async(wfid)
    assert len(wfsteps) == 4
    assert wfsteps[0]["function_name"] == child_workflow.__qualname__
    assert wfsteps[0]["child_workflow_id"] == child_id
    assert wfsteps[0]["output"] == None
    assert wfsteps[0]["error"] == None
    assert wfsteps[1]["function_name"] == "CRAWLOS.getResult"
    assert wfsteps[1]["child_workflow_id"] == child_id
    assert wfsteps[1]["output"] == child_id
    assert wfsteps[1]["error"] == None
    assert wfsteps[2]["function_name"] == stepOne.__qualname__
    assert wfsteps[3]["function_name"] == stepTwo.__qualname__


def test_callchild_last_sync(crawlos: CRAWLOS) -> None:

    @CRAWLOS.workflow()
    def parentWorkflow() -> None:
        stepOne()
        stepTwo()
        child_workflow()
        return

    @CRAWLOS.step()
    def stepOne() -> None:
        return

    @CRAWLOS.step()
    def stepTwo() -> None:
        return

    @CRAWLOS.workflow()
    def child_workflow() -> None:
        return

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        parentWorkflow()

    wfsteps = CRAWLOS.list_workflow_steps(wfid)
    assert len(wfsteps) == 4
    assert wfsteps[0]["function_name"] == stepOne.__qualname__
    assert wfsteps[1]["function_name"] == stepTwo.__qualname__
    assert wfsteps[2]["function_name"] == child_workflow.__qualname__
    assert wfsteps[3]["function_name"] == "CRAWLOS.getResult"


def test_callchild_first_async_thread(crawlos: CRAWLOS) -> None:

    @CRAWLOS.workflow()
    def parentWorkflow() -> None:
        handle = crawlos.start_workflow(child_workflow)
        handle.get_status()
        stepOne()
        stepTwo()
        return

    @CRAWLOS.step()
    def stepOne() -> None:
        return

    @CRAWLOS.step()
    def stepTwo() -> None:
        return

    @CRAWLOS.workflow()
    def child_workflow() -> None:
        return

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        parentWorkflow()

    wfsteps = CRAWLOS.list_workflow_steps(wfid)
    assert len(wfsteps) == 4
    assert wfsteps[0]["function_name"] == child_workflow.__qualname__
    assert wfsteps[1]["function_name"] == "CRAWLOS.getStatus"
    assert wfsteps[2]["function_name"] == stepOne.__qualname__
    assert wfsteps[3]["function_name"] == stepTwo.__qualname__


def test_list_steps_errors(crawlos: CRAWLOS) -> None:
    CRAWLOS.register_queue("test-queue")

    @CRAWLOS.step()
    def failing_step() -> None:
        raise Exception("fail")

    @CRAWLOS.workflow()
    def call_step() -> None:
        return failing_step()

    @CRAWLOS.workflow()
    def start_step() -> None:
        handle = CRAWLOS.start_workflow(failing_step)
        return handle.get_result()

    @CRAWLOS.workflow()
    def enqueue_step() -> None:
        handle = CRAWLOS.enqueue_workflow("test-queue", failing_step)
        return handle.get_result()

    # Test calling a failing step directly
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        with pytest.raises(Exception):
            call_step()
    wfsteps = CRAWLOS.list_workflow_steps(wfid)
    assert len(wfsteps) == 1
    assert wfsteps[0]["function_name"] == failing_step.__qualname__
    assert wfsteps[0]["child_workflow_id"] == None
    assert wfsteps[0]["output"] == None
    assert isinstance(wfsteps[0]["error"], Exception)

    # Test start_workflow on a failing step
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        with pytest.raises(Exception):
            start_step()
    wfsteps = CRAWLOS.list_workflow_steps(wfid)
    assert len(wfsteps) == 2
    assert wfsteps[0]["function_name"] == f"<temp>.{failing_step.__qualname__}"
    assert wfsteps[0]["child_workflow_id"] == f"{wfid}-1"
    assert wfsteps[0]["output"] == None
    assert wfsteps[0]["error"] == None
    assert wfsteps[1]["function_name"] == f"CRAWLOS.getResult"
    assert wfsteps[1]["child_workflow_id"] == f"{wfid}-1"
    assert wfsteps[1]["output"] == None
    assert isinstance(wfsteps[1]["error"], Exception)

    # Test enqueueing a failing step
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        with pytest.raises(Exception):
            enqueue_step()
    wfsteps = CRAWLOS.list_workflow_steps(wfid)
    assert len(wfsteps) == 2
    assert wfsteps[0]["function_name"] == f"<temp>.{failing_step.__qualname__}"
    assert wfsteps[0]["child_workflow_id"] == f"{wfid}-1"
    assert wfsteps[0]["output"] == None
    assert wfsteps[0]["error"] == None
    assert wfsteps[1]["function_name"] == f"CRAWLOS.getResult"
    assert wfsteps[1]["child_workflow_id"] == f"{wfid}-1"
    assert wfsteps[1]["output"] == None
    assert isinstance(wfsteps[1]["error"], Exception)


@pytest.mark.asyncio
async def test_list_steps_errors_async(crawlos: CRAWLOS) -> None:
    await CRAWLOS.register_queue_async("test-queue")

    @CRAWLOS.step()
    async def failing_step() -> None:
        raise Exception("fail")

    @CRAWLOS.workflow()
    async def call_step() -> None:
        return await failing_step()

    @CRAWLOS.workflow()
    async def start_step() -> None:
        handle = await CRAWLOS.start_workflow_async(failing_step)
        return await handle.get_result()

    @CRAWLOS.workflow()
    async def enqueue_step() -> None:
        handle = await CRAWLOS.enqueue_workflow_async("test-queue", failing_step)
        return await handle.get_result()

    # Test calling a failing step directly
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        with pytest.raises(Exception):
            await call_step()
    wfsteps = await CRAWLOS.list_workflow_steps_async(wfid)
    assert len(wfsteps) == 1
    assert wfsteps[0]["function_name"] == failing_step.__qualname__
    assert wfsteps[0]["child_workflow_id"] == None
    assert wfsteps[0]["output"] == None
    assert isinstance(wfsteps[0]["error"], Exception)

    # Test start_workflow on a failing step
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        with pytest.raises(Exception):
            await start_step()
    wfsteps = await CRAWLOS.list_workflow_steps_async(wfid)
    assert len(wfsteps) == 2
    assert wfsteps[0]["function_name"] == f"<temp>.{failing_step.__qualname__}"
    assert wfsteps[0]["child_workflow_id"] == f"{wfid}-1"
    assert wfsteps[0]["output"] == None
    assert wfsteps[0]["error"] == None
    assert wfsteps[1]["function_name"] == f"CRAWLOS.getResult"
    assert wfsteps[1]["child_workflow_id"] == f"{wfid}-1"
    assert wfsteps[1]["output"] == None
    assert isinstance(wfsteps[1]["error"], Exception)

    # Test enqueueing a failing step
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        with pytest.raises(Exception):
            await enqueue_step()
    wfsteps = await CRAWLOS.list_workflow_steps_async(wfid)
    assert len(wfsteps) == 2
    assert wfsteps[0]["function_name"] == f"<temp>.{failing_step.__qualname__}"
    assert wfsteps[0]["child_workflow_id"] == f"{wfid}-1"
    assert wfsteps[0]["output"] == None
    assert wfsteps[0]["error"] == None
    assert wfsteps[1]["function_name"] == f"CRAWLOS.getResult"
    assert wfsteps[1]["child_workflow_id"] == f"{wfid}-1"
    assert wfsteps[1]["output"] == None
    assert isinstance(wfsteps[1]["error"], Exception)


def test_callchild_middle_async_thread(crawlos: CRAWLOS) -> None:

    @CRAWLOS.workflow()
    def parentWorkflow() -> str:
        stepOne()
        handle = crawlos.start_workflow(child_workflow)
        handle.get_status()
        stepTwo()
        handle.get_result()
        return handle.workflow_id

    @CRAWLOS.step()
    def stepOne() -> str:
        workflow_id = CRAWLOS.workflow_id
        assert workflow_id is not None
        return workflow_id

    @CRAWLOS.step()
    def stepTwo() -> None:
        return

    @CRAWLOS.workflow()
    def child_workflow() -> str:
        workflow_id = CRAWLOS.workflow_id
        assert workflow_id is not None
        return workflow_id

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        child_id = parentWorkflow()

    wfsteps = CRAWLOS.list_workflow_steps(wfid)
    assert len(wfsteps) == 5
    assert wfsteps[0]["function_name"] == stepOne.__qualname__
    assert wfsteps[0]["child_workflow_id"] == None
    assert wfsteps[0]["output"] == wfid
    assert wfsteps[0]["error"] == None
    assert wfsteps[1]["function_name"] == child_workflow.__qualname__
    assert wfsteps[1]["child_workflow_id"] == child_id
    assert wfsteps[1]["output"] == None
    assert wfsteps[1]["error"] == None
    assert wfsteps[2]["function_name"] == "CRAWLOS.getStatus"
    assert wfsteps[3]["function_name"] == stepTwo.__qualname__
    assert wfsteps[3]["child_workflow_id"] == None
    assert wfsteps[3]["output"] == None
    assert wfsteps[3]["error"] == None
    assert wfsteps[4]["function_name"] == "CRAWLOS.getResult"
    assert wfsteps[4]["child_workflow_id"] == child_id
    assert wfsteps[4]["output"] == child_id
    assert wfsteps[4]["error"] == None


@pytest.mark.asyncio
async def test_callchild_first_asyncio(crawlos: CRAWLOS) -> None:

    @CRAWLOS.workflow()
    async def parentWorkflow() -> str:
        handle = await crawlos.start_workflow_async(child_workflow)
        child_id = await handle.get_result()
        await stepOne()
        await stepTwo()
        return child_id

    @CRAWLOS.step()
    async def stepOne() -> str:
        workflow_id = CRAWLOS.workflow_id
        assert workflow_id is not None
        return workflow_id

    @CRAWLOS.step()
    async def stepTwo() -> None:
        return

    @CRAWLOS.workflow()
    async def child_workflow() -> str:
        workflow_id = CRAWLOS.workflow_id
        assert workflow_id is not None
        return workflow_id

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = await crawlos.start_workflow_async(parentWorkflow)
        child_id = await handle.get_result()

    wfsteps = await CRAWLOS.list_workflow_steps_async(wfid)
    assert len(wfsteps) == 4
    assert wfsteps[0]["function_name"] == child_workflow.__qualname__
    assert wfsteps[0]["child_workflow_id"] == child_id
    assert wfsteps[0]["output"] == None
    assert wfsteps[0]["error"] == None
    assert wfsteps[1]["function_name"] == "CRAWLOS.getResult"
    assert wfsteps[1]["child_workflow_id"] == child_id
    assert wfsteps[1]["output"] == child_id
    assert wfsteps[1]["error"] == None
    assert wfsteps[2]["function_name"] == stepOne.__qualname__
    assert wfsteps[2]["child_workflow_id"] == None
    assert wfsteps[2]["output"] == wfid
    assert wfsteps[2]["error"] == None
    assert wfsteps[3]["function_name"] == stepTwo.__qualname__
    assert wfsteps[3]["child_workflow_id"] == None
    assert wfsteps[3]["output"] == None
    assert wfsteps[3]["error"] == None


def test_callchild_rerun_async_thread(crawlos: CRAWLOS) -> None:

    @CRAWLOS.workflow()
    def parentWorkflow() -> str:
        childwfid = str(uuid.uuid4())
        with SetWorkflowID(childwfid):
            handle = crawlos.start_workflow(child_workflow, childwfid)
            return handle.get_result()

    @CRAWLOS.workflow()
    def child_workflow(id: str) -> str:
        return id

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = crawlos.start_workflow(parentWorkflow)
        res1 = handle.get_result()

    with SetWorkflowID(wfid):
        handle = crawlos.start_workflow(parentWorkflow)
        res2 = handle.get_result()

    assert res1 == res2


def test_callchild_rerun_sync(crawlos: CRAWLOS) -> None:

    @CRAWLOS.workflow()
    def parentWorkflow() -> str:
        childwfid = str(uuid.uuid4())
        with SetWorkflowID(childwfid):
            return child_workflow(childwfid)

    @CRAWLOS.workflow()
    def child_workflow(id: str) -> str:
        return id

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        res1 = parentWorkflow()

    with SetWorkflowID(wfid):
        res2 = parentWorkflow()

    assert res1 == res2


@pytest.mark.asyncio
async def test_callchild_rerun_asyncio(crawlos: CRAWLOS) -> None:

    @CRAWLOS.workflow()
    async def parentWorkflow() -> str:
        childwfid = str(uuid.uuid4())
        with SetWorkflowID(childwfid):
            handle = await crawlos.start_workflow_async(child_workflow, childwfid)
            return await handle.get_result()

    @CRAWLOS.workflow()
    async def child_workflow(id: str) -> str:
        return id

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = await crawlos.start_workflow_async(parentWorkflow)
        res1 = await handle.get_result()

    with SetWorkflowID(wfid):
        handle = await crawlos.start_workflow_async(parentWorkflow)
        res2 = await handle.get_result()

    assert res1 == res2


def test_list_workflows_as_step(crawlos: CRAWLOS) -> None:
    workflow_event = threading.Event()
    main_thread_event = threading.Event()

    @CRAWLOS.workflow()
    def listing_workflow() -> int:
        length = len(CRAWLOS.list_workflows())
        main_thread_event.set()
        workflow_event.wait()
        return length

    @CRAWLOS.workflow()
    def simple_workflow() -> None:
        return

    # Start the workflow. It should find one workflow.
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = CRAWLOS.start_workflow(listing_workflow)
    main_thread_event.wait()

    # Run another workflow
    simple_workflow()

    # Run the listing workflow again with the same ID.
    with SetWorkflowID(wfid):
        handle_two = CRAWLOS.start_workflow(listing_workflow)

    # Complete both executions. They should each find one workflow.
    workflow_event.set()
    assert handle.get_result() == 1
    assert handle_two.get_result() == 1


def test_call_as_step_within_step(crawlos: CRAWLOS) -> None:
    # If we call any util functions within a step, it should be called directly without checkpointing

    @CRAWLOS.step()
    def getStatus(workflow_id: str) -> str:
        status = CRAWLOS.get_workflow_status(workflow_id)
        assert status is not None
        return status.status

    @CRAWLOS.workflow()
    def getStatusWorkflow() -> str:
        workflow_id = CRAWLOS.workflow_id
        assert workflow_id is not None
        return getStatus(workflow_id)

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        status = getStatusWorkflow()
        assert status == WorkflowStatusString.PENDING.value

    steps = CRAWLOS.list_workflow_steps(wfid)

    assert len(steps) == 1
    assert steps[0]["function_name"] == getStatus.__qualname__


def test_step_timing(crawlos: CRAWLOS) -> None:
    num_steps = 5
    start_time = int(time.time() * 1000)

    @CRAWLOS.step()
    def step() -> None:
        time.sleep(0.1)

    @CRAWLOS.workflow()
    def workflow() -> None:
        for _ in range(num_steps):
            step()
        CRAWLOS.set_event("key", "value")
        CRAWLOS.list_workflows()
        CRAWLOS.recv(timeout_seconds=0)

    handle = CRAWLOS.start_workflow(workflow)
    handle.get_result()

    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    for s in steps:
        assert s["started_at_epoch_ms"] and s["completed_at_epoch_ms"]
        assert s["started_at_epoch_ms"] >= start_time
        assert s["completed_at_epoch_ms"] >= s["started_at_epoch_ms"]
        if s["function_id"] < num_steps:
            assert s["completed_at_epoch_ms"] - s["started_at_epoch_ms"] >= 100


@pytest.mark.asyncio
async def test_async_step_timing(crawlos: CRAWLOS) -> None:
    num_steps = 5
    start_time = int(time.time() * 1000)

    @CRAWLOS.step()
    async def step() -> None:
        await asyncio.sleep(0.1)

    @CRAWLOS.workflow()
    async def workflow() -> None:
        for _ in range(num_steps):
            await step()
        await CRAWLOS.set_event_async("key", "value")
        await CRAWLOS.list_workflows_async()
        await CRAWLOS.recv_async(timeout_seconds=0)

    handle = await CRAWLOS.start_workflow_async(workflow)
    await handle.get_result()

    steps = await CRAWLOS.list_workflow_steps_async(handle.workflow_id)
    for s in steps:
        assert s["started_at_epoch_ms"] and s["completed_at_epoch_ms"]
        assert s["started_at_epoch_ms"] >= start_time
        assert s["completed_at_epoch_ms"] >= s["started_at_epoch_ms"]
        if s["function_id"] < num_steps:
            assert s["completed_at_epoch_ms"] - s["started_at_epoch_ms"] >= 100


def _get_result_step(steps: list[Any]) -> Any:
    matches = [s for s in steps if s["function_name"] == "CRAWLOS.getResult"]
    assert len(matches) == 1, f"expected one getResult step, got {len(matches)}"
    return matches[0]


def _only_step(steps: list[Any], function_name: str) -> Any:
    matches = [s for s in steps if s["function_name"] == function_name]
    assert len(matches) == 1, f"expected one {function_name} step, got {len(matches)}"
    return matches[0]


def test_sleep_timing(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def workflow() -> None:
        CRAWLOS.sleep(1.0)

    handle = CRAWLOS.start_workflow(workflow)
    handle.get_result()

    step = _only_step(CRAWLOS.list_workflow_steps(handle.workflow_id), "CRAWLOS.sleep")
    assert step["started_at_epoch_ms"] and step["completed_at_epoch_ms"]
    assert step["completed_at_epoch_ms"] - step["started_at_epoch_ms"] >= 1000


@pytest.mark.asyncio
async def test_sleep_timing_async(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    async def workflow() -> None:
        await CRAWLOS.sleep_async(1.0)

    handle = await CRAWLOS.start_workflow_async(workflow)
    await handle.get_result()

    steps = await CRAWLOS.list_workflow_steps_async(handle.workflow_id)
    step = _only_step(steps, "CRAWLOS.sleep")
    assert step["started_at_epoch_ms"] and step["completed_at_epoch_ms"]
    assert step["completed_at_epoch_ms"] - step["started_at_epoch_ms"] >= 1000


def test_recv_timeout_registration_is_instantaneous(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def receiver() -> Any:
        return CRAWLOS.recv(timeout_seconds=60)

    handle = CRAWLOS.start_workflow(receiver)

    # Poll rather than sleep, so the floor is our wait and not workflow startup.
    def registered() -> None:
        assert any(
            s["function_name"] == "CRAWLOS.sleep"
            for s in CRAWLOS.list_workflow_steps(handle.workflow_id)
        )

    retry_until_success(registered)
    waiting_since = time.time()
    time.sleep(1.0)
    CRAWLOS.send(handle.workflow_id, "msg")
    assert handle.get_result() == "msg"
    waited_ms = int((time.time() - waiting_since) * 1000)

    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    # The registration is abandoned on delivery, so it cannot span the wait.
    sleep_step = _only_step(steps, "CRAWLOS.sleep")
    sleep_ms = sleep_step["completed_at_epoch_ms"] - sleep_step["started_at_epoch_ms"]
    assert sleep_ms < waited_ms

    recv_step = _only_step(steps, "CRAWLOS.recv")
    assert recv_step["completed_at_epoch_ms"] - recv_step["started_at_epoch_ms"] >= 900


def test_sleep_timing_unchanged_on_replay(crawlos: CRAWLOS) -> None:
    runs: list[int] = []

    @CRAWLOS.workflow()
    def workflow() -> None:
        runs.append(1)
        CRAWLOS.sleep(1.0)

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        workflow()
    before = _only_step(CRAWLOS.list_workflow_steps(wfid), "CRAWLOS.sleep")

    # Without the PENDING reset the body is short-circuited and never re-runs.
    set_workflow_status(crawlos._sys_db, wfid, "PENDING")
    CRAWLOS._recover_pending_workflows()
    CRAWLOS.retrieve_workflow(wfid).get_result()
    assert len(runs) == 2

    after = _only_step(CRAWLOS.list_workflow_steps(wfid), "CRAWLOS.sleep")
    assert after["started_at_epoch_ms"] == before["started_at_epoch_ms"]
    assert after["completed_at_epoch_ms"] == before["completed_at_epoch_ms"]


def test_get_result_timing_from_handle(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def child() -> str:
        time.sleep(0.5)
        return "c"

    @CRAWLOS.workflow()
    def parent() -> None:
        handle = CRAWLOS.start_workflow(child)
        handle.get_result()

    handle = CRAWLOS.start_workflow(parent)
    handle.get_result()

    step = _get_result_step(CRAWLOS.list_workflow_steps(handle.workflow_id))
    assert step["started_at_epoch_ms"] and step["completed_at_epoch_ms"]
    assert step["completed_at_epoch_ms"] - step["started_at_epoch_ms"] >= 400


def test_child_workflow_row_timing(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def child() -> str:
        time.sleep(0.5)
        return "c"

    @CRAWLOS.workflow()
    def parent() -> None:
        CRAWLOS.start_workflow(child)

    handle = CRAWLOS.start_workflow(parent)
    handle.get_result()

    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    rows = [s for s in steps if s["function_name"] == child.__qualname__]
    assert len(rows) == 1
    step = rows[0]
    assert step["started_at_epoch_ms"] and step["completed_at_epoch_ms"]
    assert step["completed_at_epoch_ms"] >= step["started_at_epoch_ms"]
    # Bookkeeping: must not absorb the child's 500ms runtime.
    assert step["completed_at_epoch_ms"] - step["started_at_epoch_ms"] < 400


@pytest.mark.asyncio
async def test_child_workflow_row_timing_async(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    async def child() -> str:
        await asyncio.sleep(0.5)
        return "c"

    @CRAWLOS.workflow()
    async def parent() -> None:
        await CRAWLOS.start_workflow_async(child)

    handle = await CRAWLOS.start_workflow_async(parent)
    await handle.get_result()

    steps = await CRAWLOS.list_workflow_steps_async(handle.workflow_id)
    rows = [s for s in steps if s["function_name"] == child.__qualname__]
    assert len(rows) == 1
    step = rows[0]
    assert step["started_at_epoch_ms"] and step["completed_at_epoch_ms"]
    assert step["completed_at_epoch_ms"] >= step["started_at_epoch_ms"]
    assert step["completed_at_epoch_ms"] - step["started_at_epoch_ms"] < 400


def test_get_result_timing_sync_child(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def child() -> str:
        time.sleep(0.5)
        return "c"

    @CRAWLOS.workflow()
    def parent() -> None:
        child()

    handle = CRAWLOS.start_workflow(parent)
    handle.get_result()

    step = _get_result_step(CRAWLOS.list_workflow_steps(handle.workflow_id))
    assert step["started_at_epoch_ms"] and step["completed_at_epoch_ms"]
    assert step["completed_at_epoch_ms"] - step["started_at_epoch_ms"] >= 400


@pytest.mark.asyncio
async def test_get_result_timing_async_handle(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    async def child() -> str:
        await asyncio.sleep(0.5)
        return "c"

    @CRAWLOS.workflow()
    async def parent() -> None:
        handle = await CRAWLOS.start_workflow_async(child)
        await handle.get_result()

    handle = await CRAWLOS.start_workflow_async(parent)
    await handle.get_result()

    steps = await CRAWLOS.list_workflow_steps_async(handle.workflow_id)
    step = _get_result_step(steps)
    assert step["started_at_epoch_ms"] and step["completed_at_epoch_ms"]
    assert step["completed_at_epoch_ms"] - step["started_at_epoch_ms"] >= 400


@pytest.mark.asyncio
async def test_asyncio_wait_timing(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    async def child() -> None:
        await asyncio.sleep(0.5)

    @CRAWLOS.workflow()
    async def parent() -> None:
        handle = await CRAWLOS.start_workflow_async(child)
        await CRAWLOS.asyncio_wait([asyncio.ensure_future(handle.get_result())])

    handle = await CRAWLOS.start_workflow_async(parent)
    await handle.get_result()

    steps = await CRAWLOS.list_workflow_steps_async(handle.workflow_id)
    waits = [s for s in steps if s["function_name"] == "CRAWLOS.asyncio_wait"]
    assert len(waits) == 1
    step = waits[0]
    assert step["started_at_epoch_ms"] and step["completed_at_epoch_ms"]
    assert step["completed_at_epoch_ms"] - step["started_at_epoch_ms"] >= 400


@pytest.mark.asyncio
async def test_get_result_timing_async_direct_child(crawlos: CRAWLOS) -> None:
    """Pending.then invokes its callback only after awaiting the body."""

    @CRAWLOS.workflow()
    async def child() -> str:
        await asyncio.sleep(1.0)
        return "c"

    @CRAWLOS.workflow()
    async def parent() -> None:
        await child()

    handle = await CRAWLOS.start_workflow_async(parent)
    await handle.get_result()

    steps = await CRAWLOS.list_workflow_steps_async(handle.workflow_id)
    step = _get_result_step(steps)
    assert step["started_at_epoch_ms"] and step["completed_at_epoch_ms"]
    assert step["completed_at_epoch_ms"] - step["started_at_epoch_ms"] >= 900


def test_get_result_timing_enqueued_child(crawlos: CRAWLOS) -> None:
    """Covers the polling handle, which only an enqueued child produces."""
    queue = CRAWLOS.register_queue("timing-queue")

    @CRAWLOS.workflow()
    def child() -> str:
        time.sleep(1.0)
        return "c"

    @CRAWLOS.workflow()
    def parent() -> None:
        queue.enqueue(child).get_result()

    handle = CRAWLOS.start_workflow(parent)
    handle.get_result()

    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    get_result = _get_result_step(steps)
    assert (
        get_result["completed_at_epoch_ms"] - get_result["started_at_epoch_ms"] >= 900
    )

    marker = _only_step(steps, child.__qualname__)
    assert marker["started_at_epoch_ms"] and marker["completed_at_epoch_ms"]
    assert marker["completed_at_epoch_ms"] - marker["started_at_epoch_ms"] < 900


def test_get_result_timing_on_error(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def child() -> None:
        time.sleep(1.0)
        raise Exception("boom")

    @CRAWLOS.workflow()
    def parent() -> None:
        CRAWLOS.start_workflow(child).get_result()

    handle = CRAWLOS.start_workflow(parent)
    with pytest.raises(Exception):
        handle.get_result()

    step = _get_result_step(CRAWLOS.list_workflow_steps(handle.workflow_id))
    assert step["started_at_epoch_ms"] and step["completed_at_epoch_ms"]
    assert step["completed_at_epoch_ms"] - step["started_at_epoch_ms"] >= 900


def test_child_marker_timing_direct_call(crawlos: CRAWLOS) -> None:
    """The direct-call path builds its own child_start_time."""

    @CRAWLOS.workflow()
    def child() -> str:
        time.sleep(1.0)
        return "c"

    @CRAWLOS.workflow()
    def parent() -> None:
        child()

    handle = CRAWLOS.start_workflow(parent)
    handle.get_result()

    marker = _only_step(
        CRAWLOS.list_workflow_steps(handle.workflow_id), child.__qualname__
    )
    assert marker["started_at_epoch_ms"] and marker["completed_at_epoch_ms"]
    assert marker["completed_at_epoch_ms"] - marker["started_at_epoch_ms"] < 900


def test_get_event_timeout_registration_is_instantaneous(crawlos: CRAWLOS) -> None:
    """get_event's internal sleep is the second deliberately-unprojected call site."""

    @CRAWLOS.workflow()
    def setter() -> None:
        time.sleep(1.0)
        CRAWLOS.set_event("k", "v")

    getter_started = threading.Event()

    @CRAWLOS.workflow()
    def getter(target: str) -> Any:
        getter_started.set()
        return CRAWLOS.get_event(target, "k", timeout_seconds=60)

    target_id = str(uuid.uuid4())
    handle = CRAWLOS.start_workflow(getter, target_id)
    assert getter_started.wait(timeout=10)
    with SetWorkflowID(target_id):
        CRAWLOS.start_workflow(setter)
    assert handle.get_result() == "v"

    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    sleep_step = _only_step(steps, "CRAWLOS.sleep")
    assert sleep_step["completed_at_epoch_ms"] - sleep_step["started_at_epoch_ms"] < 900

    get_event_step = _only_step(steps, "CRAWLOS.getEvent")
    span = (
        get_event_step["completed_at_epoch_ms"] - get_event_step["started_at_epoch_ms"]
    )
    assert span >= 900


def _completed_workflow_id(crawlos: CRAWLOS) -> str:
    @CRAWLOS.workflow()
    def workflow() -> None:
        return

    handle = CRAWLOS.start_workflow(workflow)
    handle.get_result()
    return handle.workflow_id


def test_step_conflict_over_child_workflow_row(crawlos: CRAWLOS) -> None:
    workflow_id = _completed_workflow_id(crawlos)

    crawlos._sys_db.record_operation_result(
        {
            "workflow_uuid": workflow_id,
            "function_id": 10,
            "function_name": "child.wf",
            "output": None,
            "error": None,
            "serialization": None,
            "started_at_epoch_ms": int(time.time() * 1000),
            "child_workflow_id": str(uuid.uuid4()),
        }
    )

    result: OperationResultInternal = {
        "workflow_uuid": workflow_id,
        "function_id": 10,
        "function_name": "a.step",
        "output": "1",
        "error": None,
        "serialization": None,
        "started_at_epoch_ms": int(time.time() * 1000),
        "child_workflow_id": None,
    }
    with pytest.raises(CRAWLOSWorkflowConflictIDError):
        # Explicit far-future completion time so it can't equal the child row's same-millisecond completed_at.
        crawlos._sys_db.record_operation_result(
            result, completed_at_epoch_ms=int(time.time() * 1000) + 3_600_000
        )


def test_step_conflict_over_row_without_completion(crawlos: CRAWLOS) -> None:
    """No current write path leaves one NULL, so the row is built by hand."""
    workflow_id = _completed_workflow_id(crawlos)

    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.insert(SystemSchema.operation_outputs).values(
                workflow_uuid=workflow_id,
                function_id=11,
                function_name="legacy.step",
                child_workflow_id=str(uuid.uuid4()),
            )
        )

    result: OperationResultInternal = {
        "workflow_uuid": workflow_id,
        "function_id": 11,
        "function_name": "a.step",
        "output": "1",
        "error": None,
        "serialization": None,
        "started_at_epoch_ms": int(time.time() * 1000),
        "child_workflow_id": None,
    }
    with pytest.raises(CRAWLOSWorkflowConflictIDError):
        crawlos._sys_db.record_operation_result(result)


def test_list_workflows_by_parent(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def child_workflow(name: str) -> str:
        return f"child_{name}"

    @CRAWLOS.workflow()
    def parent_workflow() -> tuple[str, str, str]:
        parent_id = CRAWLOS.workflow_id
        assert parent_id is not None
        # Start multiple child workflows
        child_workflow("sync")
        handle1 = crawlos.start_workflow(child_workflow, "async1")
        handle2 = crawlos.start_workflow(child_workflow, "async2")
        handle1.get_result()
        handle2.get_result()
        return parent_id, handle1.workflow_id, handle2.workflow_id

    # Run the parent workflow
    parent_id = str(uuid.uuid4())
    with SetWorkflowID(parent_id):
        _, async_child1_id, async_child2_id = parent_workflow()

    # The sync child workflow ID follows the pattern: parent_id-function_id
    sync_child_id = f"{parent_id}-1"

    # Verify each child handle has correct parent_workflow_id
    sync_child_status = CRAWLOS.get_workflow_status(sync_child_id)
    assert sync_child_status is not None
    assert sync_child_status.parent_workflow_id == parent_id

    async_child1_status = CRAWLOS.get_workflow_status(async_child1_id)
    assert async_child1_status is not None
    assert async_child1_status.parent_workflow_id == parent_id

    async_child2_status = CRAWLOS.get_workflow_status(async_child2_id)
    assert async_child2_status is not None
    assert async_child2_status.parent_workflow_id == parent_id

    # List all workflows - should have parent + 3 children
    all_workflows = CRAWLOS.list_workflows()
    assert len(all_workflows) == 4

    # List workflows by parent_workflow_id - should only return the 3 children
    children = CRAWLOS.list_workflows(parent_workflow_id=parent_id)
    assert len(children) == 3
    for child in children:
        assert child.parent_workflow_id == parent_id
        assert child.name == child_workflow.__qualname__

    # Verify parent workflow has no parent
    parent_status = CRAWLOS.get_workflow_status(parent_id)
    assert parent_status is not None
    assert parent_status.parent_workflow_id is None

    # Filter with non-existent parent ID returns nothing
    no_children = CRAWLOS.list_workflows(parent_workflow_id="nonexistent")
    assert len(no_children) == 0

    # Test searching by parent_workflow_id as a list
    children = CRAWLOS.list_workflows(parent_workflow_id=[parent_id, "nonexistent"])
    assert len(children) == 3
    no_children = CRAWLOS.list_workflows(
        parent_workflow_id=["nonexistent", "also_nonexistent"]
    )
    assert len(no_children) == 0


def test_list_workflows_has_parent(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def child_workflow() -> None:
        return

    @CRAWLOS.workflow()
    def parent_workflow() -> None:
        child_workflow()

    # Run a parent workflow (which starts a child) and a standalone workflow
    parent_id = str(uuid.uuid4())
    with SetWorkflowID(parent_id):
        parent_workflow()

    standalone_id = str(uuid.uuid4())
    with SetWorkflowID(standalone_id):
        child_workflow()

    # All workflows: parent + child + standalone = 3
    all_wfs = CRAWLOS.list_workflows()
    assert len(all_wfs) == 3

    # has_parent=True returns only the child (which has a parent)
    with_parent = CRAWLOS.list_workflows(has_parent=True)
    assert len(with_parent) == 1
    assert with_parent[0].parent_workflow_id == parent_id

    # has_parent=False returns workflows without a parent
    without_parent = CRAWLOS.list_workflows(has_parent=False)
    assert len(without_parent) == 2
    ids = {wf.workflow_id for wf in without_parent}
    assert parent_id in ids
    assert standalone_id in ids


def test_get_workflow_aggregates(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def workflow_a() -> None:
        return

    @CRAWLOS.workflow()
    def workflow_b() -> None:
        raise Exception("fail")

    # Run some workflows
    for _ in range(3):
        workflow_a()

    for _ in range(2):
        with pytest.raises(Exception):
            workflow_b()

    # Group by status
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_status=True, select_count=True
    )
    status_map = {r["group"]["status"]: r["count"] for r in results}
    assert status_map["SUCCESS"] == 3
    assert status_map["ERROR"] == 2

    # Group by name
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_name=True, select_count=True
    )
    name_map = {r["group"]["name"]: r["count"] for r in results}
    assert name_map[workflow_a.__qualname__] == 3
    assert name_map[workflow_b.__qualname__] == 2

    # Group by both status and name
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_status=True, group_by_name=True, select_count=True
    )
    combo_map = {
        (r["group"]["status"], r["group"]["name"]): r["count"] for r in results
    }
    assert combo_map[("SUCCESS", workflow_a.__qualname__)] == 3
    assert combo_map[("ERROR", workflow_b.__qualname__)] == 2

    # Filter by status
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_name=True, status=["SUCCESS"], select_count=True
    )
    assert len(results) == 1
    assert results[0]["group"]["name"] == workflow_a.__qualname__
    assert results[0]["count"] == 3

    # Filter by name
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_status=True, name=[workflow_b.__qualname__], select_count=True
    )
    assert len(results) == 1
    assert results[0]["group"]["status"] == "ERROR"
    assert results[0]["count"] == 2

    # Filter by workflow_id_prefix
    # Run workflows with known prefixes
    with SetWorkflowID("agg-prefix-1"):
        workflow_a()
    with SetWorkflowID("agg-prefix-2"):
        workflow_a()

    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_name=True, workflow_id_prefix=["agg-prefix"], select_count=True
    )
    assert len(results) == 1
    assert results[0]["group"]["name"] == workflow_a.__qualname__
    assert results[0]["count"] == 2

    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_status=True,
        workflow_id_prefix=["nonexistent-prefix"],
        select_count=True,
    )
    assert len(results) == 0

    # No group_by flags should raise
    with pytest.raises(ValueError, match="At least one group_by flag must be set"):
        crawlos._sys_db.get_workflow_aggregates(select_count=True)

    # No select_ flags should raise
    with pytest.raises(ValueError, match="At least one select_ flag must be set"):
        crawlos._sys_db.get_workflow_aggregates(group_by_status=True)

    # time_bucket_size_ms alone (1-hour buckets = 3_600_000 ms)
    one_hour_ms = 3_600_000
    results = crawlos._sys_db.get_workflow_aggregates(
        time_bucket_size_ms=one_hour_ms, select_count=True
    )
    assert len(results) >= 1
    # Each bucket value must be a multiple of the bucket size
    for r in results:
        tb = r["group"]["time_bucket"]
        assert isinstance(tb, str)
        assert int(tb) % one_hour_ms == 0
    # Total count across all buckets equals total workflows run so far
    assert sum(r["count"] or 0 for r in results) >= 7  # 3 + 2 + 2 prefix runs

    # time_bucket_size_ms combined with group_by_status
    results = crawlos._sys_db.get_workflow_aggregates(
        time_bucket_size_ms=one_hour_ms, group_by_status=True, select_count=True
    )
    success_total = sum(
        r["count"] or 0 for r in results if r["group"]["status"] == "SUCCESS"
    )
    error_total = sum(
        r["count"] or 0 for r in results if r["group"]["status"] == "ERROR"
    )
    assert success_total >= 5
    assert error_total == 2

    # time_bucket_size_ms with a status filter (1-minute buckets = 60_000 ms)
    one_minute_ms = 60_000
    results = crawlos._sys_db.get_workflow_aggregates(
        time_bucket_size_ms=one_minute_ms, status=["ERROR"], select_count=True
    )
    assert len(results) >= 1
    for r in results:
        assert isinstance(r["group"]["time_bucket"], str)
        assert int(r["group"]["time_bucket"]) % one_minute_ms == 0
    assert sum(r["count"] or 0 for r in results) == 2

    # must be > 0
    with pytest.raises(ValueError, match="time_bucket_size_ms must be > 0"):
        crawlos._sys_db.get_workflow_aggregates(time_bucket_size_ms=0, select_count=True)


def test_get_workflow_aggregates_completed_dequeued(
    crawlos: CRAWLOS, skip_with_sqlite_imprecise_time: None
) -> None:
    @CRAWLOS.workflow()
    def workflow_ok() -> None:
        return

    @CRAWLOS.workflow()
    def workflow_fail() -> None:
        raise Exception("fail")

    @CRAWLOS.workflow()
    def workflow_queued() -> str:
        return "done"

    queue = CRAWLOS.register_queue(f"agg_test_queue_{uuid.uuid4()}")

    before_all = datetime.now().isoformat()

    # Three SUCCESS, two ERROR — all run synchronously so started_at_epoch_ms is NULL.
    for _ in range(3):
        workflow_ok()
    for _ in range(2):
        with pytest.raises(Exception):
            workflow_fail()

    after_sync = datetime.now().isoformat()

    # One enqueued workflow — gets started_at_epoch_ms populated on dequeue.
    handle = queue.enqueue(workflow_queued)
    assert handle.get_result() == "done"

    after_all = datetime.now().isoformat()

    # completed_after/completed_before: window covers all six completions.
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_status=True,
        completed_after=before_all,
        completed_before=after_all,
        select_count=True,
    )
    status_map = {r["group"]["status"]: r["count"] for r in results}
    assert status_map.get("SUCCESS") == 4  # 3 sync + 1 queued
    assert status_map.get("ERROR") == 2

    # completed_before before any work: matches nothing.
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_status=True, completed_before=before_all, select_count=True
    )
    assert results == []

    # dequeued_after/dequeued_before: only the queued workflow has started_at_epoch_ms.
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_status=True,
        dequeued_after=before_all,
        dequeued_before=after_all,
        select_count=True,
    )
    status_map = {r["group"]["status"]: r["count"] for r in results}
    assert status_map == {"SUCCESS": 1}

    # dequeued window strictly before the enqueue: matches nothing.
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_status=True,
        dequeued_after=before_all,
        dequeued_before=after_sync,
        select_count=True,
    )
    assert results == []


def test_get_workflow_aggregates_filters(crawlos: CRAWLOS, skip_with_sqlite: None) -> None:
    @CRAWLOS.workflow()
    def child_workflow() -> None:
        return

    @CRAWLOS.workflow()
    def parent_workflow() -> None:
        child_workflow()

    @CRAWLOS.workflow()
    def standalone_workflow() -> None:
        return

    # Parent (+ child) and a standalone workflow.
    parent_id = str(uuid.uuid4())
    with SetWorkflowID(parent_id):
        parent_workflow()
    standalone_id = str(uuid.uuid4())
    with SetWorkflowID(standalone_id):
        standalone_workflow()

    # parent_workflow_id: only the child matches.
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_name=True, select_count=True, parent_workflow_id=[parent_id]
    )
    assert {r["group"]["name"]: r["count"] for r in results} == {
        child_workflow.__qualname__: 1
    }

    # has_parent=True: only the child; has_parent=False: parent + standalone.
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_status=True, select_count=True, has_parent=True
    )
    assert sum(r["count"] or 0 for r in results) == 1
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_status=True, select_count=True, has_parent=False
    )
    assert sum(r["count"] or 0 for r in results) == 2

    # workflow_ids: restrict to a specific set.
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_status=True, select_count=True, workflow_ids=[standalone_id]
    )
    assert sum(r["count"] or 0 for r in results) == 1

    # Fork the standalone workflow, exercising forked_from / was_forked_from.
    forked = CRAWLOS.fork_workflow(standalone_id, 1)
    forked.get_result()
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_status=True, select_count=True, was_forked_from=True
    )
    assert sum(r["count"] or 0 for r in results) == 1  # the original
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_status=True, select_count=True, forked_from=[standalone_id]
    )
    assert sum(r["count"] or 0 for r in results) == 1  # the fork

    # attributes: only workflows tagged with matching attributes match.
    with SetWorkflowAttributes({"tenant": "acme"}):
        tagged_id = str(uuid.uuid4())
        with SetWorkflowID(tagged_id):
            standalone_workflow()
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_status=True, select_count=True, attributes={"tenant": "acme"}
    )
    assert sum(r["count"] or 0 for r in results) == 1


def test_get_workflow_aggregates_select_min_created_at(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def workflow_a() -> None:
        return

    @CRAWLOS.workflow()
    def workflow_b() -> None:
        return

    # Three workflow_a runs with a small gap so min(created_at) is unambiguous,
    # then one workflow_b.
    h1 = CRAWLOS.start_workflow(workflow_a)
    h1.get_result()
    a_first_created_at = CRAWLOS.get_workflow_status(h1.workflow_id).created_at  # type: ignore[union-attr]

    time.sleep(0.05)
    h2 = CRAWLOS.start_workflow(workflow_a)
    h2.get_result()
    time.sleep(0.05)
    h3 = CRAWLOS.start_workflow(workflow_a)
    h3.get_result()

    time.sleep(0.05)
    h4 = CRAWLOS.start_workflow(workflow_b)
    h4.get_result()
    b_created_at = CRAWLOS.get_workflow_status(h4.workflow_id).created_at  # type: ignore[union-attr]

    # select_min_created_at alone — count must be None on every row.
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_name=True, select_min_created_at=True
    )
    by_name = {r["group"]["name"]: r for r in results}
    assert by_name[workflow_a.__qualname__]["count"] is None
    assert by_name[workflow_b.__qualname__]["count"] is None
    assert by_name[workflow_a.__qualname__]["min_created_at"] == a_first_created_at
    assert by_name[workflow_b.__qualname__]["min_created_at"] == b_created_at

    # Both flags together — both fields populated on every row.
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_name=True, select_count=True, select_min_created_at=True
    )
    by_name = {r["group"]["name"]: r for r in results}
    assert by_name[workflow_a.__qualname__]["count"] == 3
    assert by_name[workflow_a.__qualname__]["min_created_at"] == a_first_created_at
    assert by_name[workflow_b.__qualname__]["count"] == 1
    assert by_name[workflow_b.__qualname__]["min_created_at"] == b_created_at

    # select_count alone — min_created_at must be None on every row.
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_name=True, select_count=True
    )
    by_name = {r["group"]["name"]: r for r in results}
    assert by_name[workflow_a.__qualname__]["count"] == 3
    assert by_name[workflow_a.__qualname__]["min_created_at"] is None
    assert by_name[workflow_b.__qualname__]["min_created_at"] is None

    # Queue-oldest-item pattern: group by queue_name with a status filter.
    queue = CRAWLOS.register_queue(f"agg_min_q_{uuid.uuid4()}")
    qh1 = queue.enqueue(workflow_a)
    qh1.get_result()
    q_first_created_at = CRAWLOS.get_workflow_status(qh1.workflow_id).created_at  # type: ignore[union-attr]
    time.sleep(0.05)
    qh2 = queue.enqueue(workflow_a)
    qh2.get_result()

    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_queue_name=True,
        queue_name=[queue.name],
        select_count=True,
        select_min_created_at=True,
    )
    assert len(results) == 1
    assert results[0]["group"]["queue_name"] == queue.name
    assert results[0]["count"] == 2
    assert results[0]["min_created_at"] == q_first_created_at


def test_get_workflow_aggregates_select_max_durations(
    crawlos: CRAWLOS, skip_with_sqlite_imprecise_time: None
) -> None:
    @CRAWLOS.workflow()
    def workflow_sync() -> None:
        return

    @CRAWLOS.workflow()
    def workflow_queued() -> str:
        return "done"

    queue = CRAWLOS.register_queue(f"agg_max_q_{uuid.uuid4()}")

    # Two sync workflows: started_at_epoch_ms is NULL, so they are excluded
    # from max_queue_wait_ms but included in max_total_latency_ms.
    for _ in range(2):
        workflow_sync()

    # Two queued workflows: started_at_epoch_ms is populated, so they
    # contribute to both maxes.
    qh1 = queue.enqueue(workflow_queued)
    assert qh1.get_result() == "done"
    qh2 = queue.enqueue(workflow_queued)
    assert qh2.get_result() == "done"

    # Only maxes selected — counts and timestamps must be None.
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_status=True,
        status=["SUCCESS"],
        select_max_queue_wait_ms=True,
        select_max_total_latency_ms=True,
    )
    assert len(results) == 1
    r = results[0]
    assert r["count"] is None
    assert r["min_created_at"] is None
    # Both queued workflows have a non-negative wait; sync workflows are
    # NULL-skipped by MAX.
    assert r["max_queue_wait_ms"] is not None
    assert r["max_queue_wait_ms"] >= 0
    # All four SUCCESS workflows have completed_at - created_at >= 0.
    assert r["max_total_latency_ms"] is not None
    assert r["max_total_latency_ms"] >= 0

    # Grouped by name: sync group has no max_queue_wait_ms (all rows NULL on
    # started_at), but does have a total latency. Queued group has both.
    results = crawlos._sys_db.get_workflow_aggregates(
        group_by_name=True,
        select_count=True,
        select_max_queue_wait_ms=True,
        select_max_total_latency_ms=True,
    )
    by_name = {r["group"]["name"]: r for r in results}

    sync_row = by_name[workflow_sync.__qualname__]
    assert sync_row["count"] == 2
    assert sync_row["max_queue_wait_ms"] is None  # all NULL → MAX is NULL
    assert sync_row["max_total_latency_ms"] is not None
    assert sync_row["max_total_latency_ms"] >= 0

    queued_row = by_name[workflow_queued.__qualname__]
    assert queued_row["count"] == 2
    assert queued_row["max_queue_wait_ms"] is not None
    assert queued_row["max_queue_wait_ms"] >= 0
    assert queued_row["max_total_latency_ms"] is not None
    # For any individual row, total_latency >= queue_wait (since
    # total = wait + execution). Therefore MAX(total) >= MAX(wait):
    # the row producing MAX(wait) has total >= its wait, and MAX(total)
    # is at least that row's total.
    assert queued_row["max_total_latency_ms"] >= queued_row["max_queue_wait_ms"]


def test_get_workflow_aggregates_in_flight_query_plan(
    crawlos: CRAWLOS, skip_with_sqlite: None
) -> None:
    """The queues-page aggregate (app-scoped in-flight counts) must run index-only on
    idx_workflow_status_in_flight_v2, not fetch the row of every in-flight workflow."""
    ws = SystemSchema.workflow_status
    now = int(time.time() * 1000)
    statuses = ["ENQUEUED", "PENDING"] + ["SUCCESS"] * 18
    # A tenth of the table is in flight, so the partial index is small relative to the heap.
    rows = [
        {
            "workflow_uuid": f"agg-plan-{i}-{uuid.uuid4()}",
            "name": "plan_probe",
            "status": statuses[i % 20],
            "created_at": now,
            "updated_at": now,
            "queue_name": f"agg-plan-q{i % 3}",
            "application_name": crawlos._sys_db.app_name,
        }
        for i in range(1000)
    ]
    with crawlos._sys_db.engine.begin() as conn:
        conn.execute(sa.insert(ws), rows)

    def probe_total(results: List[Any]) -> int:
        return sum(
            r["count"]
            for r in results
            if (r["group"]["queue_name"] or "").startswith("agg-plan-q")
        )

    captured: List[Tuple[str, Any]] = []

    def before_cursor_execute(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        if "GROUP BY" in statement:
            captured.append((statement, parameters))

    event.listen(crawlos._sys_db.engine, "before_cursor_execute", before_cursor_execute)
    try:
        in_flight = crawlos._sys_db.get_workflow_aggregates(
            group_by_queue_name=True,
            group_by_status=True,
            select_count=True,
            status=["ENQUEUED", "PENDING"],
        )
    finally:
        event.remove(
            crawlos._sys_db.engine, "before_cursor_execute", before_cursor_execute
        )
    assert probe_total(in_flight) == 100
    # A status outside the in-flight pair must not pick up the in-flight predicate.
    mixed = crawlos._sys_db.get_workflow_aggregates(
        group_by_queue_name=True, select_count=True, status=["PENDING", "SUCCESS"]
    )
    assert probe_total(mixed) == 950

    assert captured
    statement, parameters = captured[0]
    assert "application_name" in statement
    details = explain_with_index_scans_only(
        crawlos, "workflow_status", statement, parameters
    )
    assert any(
        "Index Only Scan using idx_workflow_status_in_flight_v2" in d for d in details
    ), details


def test_get_step_aggregates(crawlos: CRAWLOS) -> None:
    @CRAWLOS.step()
    def step_ok() -> None:
        return

    @CRAWLOS.step()
    def step_fail() -> None:
        raise Exception("step error")

    @CRAWLOS.workflow()
    def wf_ok() -> None:
        step_ok()

    @CRAWLOS.workflow()
    def wf_two_steps() -> None:
        step_ok()
        step_ok()

    @CRAWLOS.workflow()
    def wf_fail() -> None:
        step_fail()

    # 3 wf_ok runs → 3 step_ok rows.
    for _ in range(3):
        wf_ok()
    # 1 wf_two_steps run → 2 more step_ok rows (5 total).
    wf_two_steps()
    # 2 wf_fail runs → 2 step_fail rows with error set.
    for _ in range(2):
        with pytest.raises(Exception):
            wf_fail()

    # Group by function_name + select_count
    results = crawlos._sys_db.get_step_aggregates(
        group_by_function_name=True, select_count=True
    )
    by_fn = {r["group"]["function_name"]: r["count"] for r in results}
    assert by_fn[step_ok.__qualname__] == 5
    assert by_fn[step_fail.__qualname__] == 2

    # Group by status (derived from `error IS NULL`)
    results = crawlos._sys_db.get_step_aggregates(group_by_status=True, select_count=True)
    by_status = {r["group"]["status"]: r["count"] for r in results}
    assert by_status["SUCCESS"] == 5
    assert by_status["ERROR"] == 2

    # Group by both function_name and status
    results = crawlos._sys_db.get_step_aggregates(
        group_by_function_name=True, group_by_status=True, select_count=True
    )
    combo = {
        (r["group"]["function_name"], r["group"]["status"]): r["count"] for r in results
    }
    assert combo[(step_ok.__qualname__, "SUCCESS")] == 5
    assert combo[(step_fail.__qualname__, "ERROR")] == 2

    # Filter by status
    results = crawlos._sys_db.get_step_aggregates(
        group_by_function_name=True, status=["ERROR"], select_count=True
    )
    assert len(results) == 1
    assert results[0]["group"]["function_name"] == step_fail.__qualname__
    assert results[0]["count"] == 2

    # Filter by function_name
    results = crawlos._sys_db.get_step_aggregates(
        group_by_status=True,
        function_name=[step_ok.__qualname__],
        select_count=True,
    )
    assert len(results) == 1
    assert results[0]["group"]["status"] == "SUCCESS"
    assert results[0]["count"] == 5

    # Filter by workflow_id_prefix
    with SetWorkflowID("step-agg-prefix-1"):
        wf_ok()
    with SetWorkflowID("step-agg-prefix-2"):
        wf_ok()
    results = crawlos._sys_db.get_step_aggregates(
        group_by_function_name=True,
        workflow_id_prefix=["step-agg-prefix"],
        select_count=True,
    )
    assert len(results) == 1
    assert results[0]["group"]["function_name"] == step_ok.__qualname__
    assert results[0]["count"] == 2

    results = crawlos._sys_db.get_step_aggregates(
        group_by_function_name=True,
        workflow_id_prefix=["nonexistent-prefix"],
        select_count=True,
    )
    assert len(results) == 0

    # No group_by flags should raise
    with pytest.raises(ValueError, match="At least one group_by flag must be set"):
        crawlos._sys_db.get_step_aggregates(select_count=True)

    # No select_ flags should raise
    with pytest.raises(ValueError, match="At least one select_ flag must be set"):
        crawlos._sys_db.get_step_aggregates(group_by_function_name=True)

    # time_bucket_size_ms <= 0 should raise
    with pytest.raises(ValueError, match="time_bucket_size_ms must be > 0"):
        crawlos._sys_db.get_step_aggregates(time_bucket_size_ms=0, select_count=True)

    # time_bucket_size_ms alone (1-hour buckets)
    one_hour_ms = 3_600_000
    results = crawlos._sys_db.get_step_aggregates(
        time_bucket_size_ms=one_hour_ms, select_count=True
    )
    assert len(results) >= 1
    for r in results:
        tb = r["group"]["time_bucket"]
        assert isinstance(tb, str)
        assert int(tb) % one_hour_ms == 0


def test_get_step_aggregates_completed_window_and_max(
    crawlos: CRAWLOS, skip_with_sqlite_imprecise_time: None
) -> None:
    @CRAWLOS.step()
    def quick_step() -> None:
        return

    @CRAWLOS.step()
    def slow_step() -> None:
        time.sleep(0.05)

    @CRAWLOS.workflow()
    def child() -> None:
        return

    @CRAWLOS.workflow()
    def parent() -> None:
        child()
        quick_step()
        slow_step()

    before_all = datetime.now().isoformat()
    parent()
    after_all = datetime.now().isoformat()

    results = crawlos._sys_db.get_step_aggregates(
        group_by_function_name=True,
        completed_after=before_all,
        completed_before=after_all,
        select_count=True,
        select_max_duration_ms=True,
    )
    by_fn = {r["group"]["function_name"]: r for r in results}

    # Real steps: both timestamps set → max_duration_ms populated.
    quick_row = by_fn[quick_step.__qualname__]
    assert quick_row["count"] == 1
    assert quick_row["max_duration_ms"] is not None
    assert quick_row["max_duration_ms"] >= 0

    slow_row = by_fn[slow_step.__qualname__]
    assert slow_row["count"] == 1
    assert slow_row["max_duration_ms"] is not None
    # slow_step sleeps 50ms — the recorded duration should reflect that.
    assert slow_row["max_duration_ms"] >= 40

    child_wf_row = by_fn[child.__qualname__]
    assert child_wf_row["count"] == 1
    assert child_wf_row["max_duration_ms"] is not None

    get_result_row = by_fn["CRAWLOS.getResult"]
    assert get_result_row["count"] == 1
    assert get_result_row["max_duration_ms"] is not None

    # completed_before before any work: matches nothing.
    results = crawlos._sys_db.get_step_aggregates(
        group_by_function_name=True,
        completed_before=before_all,
        select_count=True,
    )
    assert results == []

    # select_max_duration_ms alone — counts must be None.
    results = crawlos._sys_db.get_step_aggregates(
        group_by_function_name=True,
        function_name=[quick_step.__qualname__, slow_step.__qualname__],
        select_max_duration_ms=True,
    )
    by_fn = {r["group"]["function_name"]: r for r in results}
    assert by_fn[quick_step.__qualname__]["count"] is None
    assert by_fn[quick_step.__qualname__]["max_duration_ms"] is not None
    assert by_fn[slow_step.__qualname__]["count"] is None
    assert by_fn[slow_step.__qualname__]["max_duration_ms"] is not None


def test_step_counts_query_plan(crawlos: CRAWLOS, skip_with_sqlite: None) -> None:
    """App-scoped step counts by function name (get_metrics, get_step_aggregates) must run
    index-only on idx_operation_outputs_completed_at_function_name_v2."""
    prefix = f"step-plan-{uuid.uuid4().hex[:8]}"
    now = int(time.time() * 1000)
    # One step every 3.6s for two hours; the queried window holds the newest 200.
    rows = [
        {
            "workflow_uuid": f"{prefix}-{i // 10}",
            "function_id": i % 10,
            "function_name": f"{prefix}.step_{i % 5}",
            "started_at_epoch_ms": now - (2000 - i) * 3600 - 5,
            "completed_at_epoch_ms": now - (2000 - i) * 3600,
            "application_name": crawlos._sys_db.app_name,
            "retention_timestamp": now,
        }
        for i in range(2000)
    ]
    with crawlos._sys_db.engine.begin() as conn:
        conn.execute(sa.insert(SystemSchema.operation_outputs), rows)

    def iso(epoch_ms: int) -> str:
        return datetime.fromtimestamp(epoch_ms / 1000, timezone.utc).isoformat()

    # Midway between two steps, so millisecond rounding can't move the boundary.
    window_start = now - 721_800
    captured: List[Tuple[str, Any]] = []

    def before_cursor_execute(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        if "operation_outputs" in statement and "GROUP BY" in statement:
            captured.append((statement, parameters))

    event.listen(crawlos._sys_db.engine, "before_cursor_execute", before_cursor_execute)
    try:
        aggregates = crawlos._sys_db.get_step_aggregates(
            group_by_function_name=True,
            select_count=True,
            completed_after=iso(window_start),
        )
        metrics = crawlos._sys_db.get_metrics(iso(window_start), iso(now + 1000))
    finally:
        event.remove(
            crawlos._sys_db.engine, "before_cursor_execute", before_cursor_execute
        )
    expected = {f"{prefix}.step_{i}": 40 for i in range(5)}
    assert {
        r["group"]["function_name"]: r["count"]
        for r in aggregates
        if (r["group"]["function_name"] or "").startswith(prefix)
    } == expected
    assert {
        m["metric_name"]: m["value"]
        for m in metrics
        if m["metric_type"] == "step_count" and m["metric_name"].startswith(prefix)
    } == expected

    assert len(captured) == 2
    covered = (
        "Index Only Scan using idx_operation_outputs_completed_at_function_name_v2"
    )
    for statement, parameters in captured:
        assert "application_name" in statement
        details = explain_with_index_scans_only(
            crawlos, "operation_outputs", statement, parameters
        )
        assert any(covered in d for d in details), details


def _bound_values(parameters: Any) -> List[Any]:
    """Flatten a driver parameter set: psycopg passes a dict, sqlite3 a tuple."""
    if isinstance(parameters, dict):
        return list(parameters.values())
    if isinstance(parameters, (list, tuple)):
        values: List[Any] = []
        for parameter in parameters:
            values.extend(_bound_values(parameter))
        return values
    return [parameters]


def test_time_filters_bind_as_integers(crawlos: CRAWLOS) -> None:
    """Every epoch-ms time filter must bind as an int, not a float: a float bind has
    Postgres cast the BIGINT column to double precision, costing the query its index."""

    ts = "2026-01-01T00:00:00+00:00"
    epoch_ms = int(datetime.fromisoformat(ts).timestamp() * 1000)
    sys_db = crawlos._sys_db

    def list_workflows() -> Any:
        return sys_db.list_workflows(
            start_time=ts,
            end_time=ts,
            completed_after=ts,
            completed_before=ts,
            dequeued_after=ts,
            dequeued_before=ts,
        )

    def workflow_aggregates() -> Any:
        return sys_db.get_workflow_aggregates(
            group_by_status=True,
            select_count=True,
            start_time=ts,
            end_time=ts,
            completed_after=ts,
            completed_before=ts,
            dequeued_after=ts,
            dequeued_before=ts,
        )

    def step_aggregates() -> Any:
        return sys_db.get_step_aggregates(
            group_by_status=True,
            select_count=True,
            completed_after=ts,
            completed_before=ts,
        )

    # Each filter, and the number of epoch-ms bounds it emits.
    cases: List[Tuple[str, Callable[[], Any], int]] = [
        ("list_workflows", list_workflows, 6),
        ("get_workflow_aggregates", workflow_aggregates, 6),
        ("get_step_aggregates", step_aggregates, 2),
    ]

    captured: List[Any] = []
    test_thread = threading.get_ident()

    def before_cursor_execute(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        # Queue pollers share this engine; only this thread's statements are ours.
        if threading.get_ident() == test_thread:
            captured.append(parameters)

    for name, call, expected_bounds in cases:
        captured.clear()
        event.listen(sys_db.engine, "before_cursor_execute", before_cursor_execute)
        try:
            call()
        finally:
            event.remove(sys_db.engine, "before_cursor_execute", before_cursor_execute)
        values = [v for parameters in captured for v in _bound_values(parameters)]
        assert not [v for v in values if isinstance(v, float)], name
        assert values.count(epoch_ms) == expected_bounds, name


def _make_sysdb(pool_size: int = 2, **kwargs: Any) -> SystemDatabase:
    """A second handle on the test system database, so a test can pick its timeout."""
    return SystemDatabase.create(
        system_database_url=postgres_urls()[1],
        engine_kwargs={"pool_size": pool_size},
        engine=None,
        schema="crawlos",
        serializer=DefaultSerializer(),
        executor_id=None,
        **kwargs,
    )


def test_observability_queries_carry_a_statement_timeout(
    skip_with_sqlite: None, crawlos: CRAWLOS
) -> None:
    with crawlos._sys_db._observability_query() as c:
        assert c.execute(sa.text("SHOW statement_timeout")).scalar() == "30s"


def test_observability_statement_timeout_does_not_leak(
    skip_with_sqlite: None, crawlos: CRAWLOS
) -> None:
    """SET LOCAL, so the cap dies with its transaction rather than riding the
    pooled connection into unrelated queries."""
    # A one-connection pool, so the next transaction is guaranteed the same session:
    # against a larger pool this draws a different connection and proves nothing.
    sys_db = _make_sysdb(pool_size=1)
    try:
        with sys_db._observability_query() as c:
            assert c.execute(sa.text("SHOW statement_timeout")).scalar() == "30s"
            session = id(c.connection.dbapi_connection)

        with sys_db.engine.begin() as c:
            assert id(c.connection.dbapi_connection) == session
            assert c.execute(sa.text("SHOW statement_timeout")).scalar() == "0"
    finally:
        sys_db.destroy()


def test_every_observability_query_sets_the_timeout(
    skip_with_sqlite: None, crawlos: CRAWLOS
) -> None:
    """Each capped method must issue the cap on its own transaction. Reverting any
    one of them to a plain engine.begin() has to fail here."""
    sys_db = crawlos._sys_db

    @CRAWLOS.workflow()
    def simple_workflow() -> int:
        return step()

    @CRAWLOS.step()
    def step() -> int:
        return 1

    assert simple_workflow() == 1
    wfid = CRAWLOS.list_workflows()[0].workflow_id
    now = datetime.now(timezone.utc)
    start = (now - timedelta(hours=1)).isoformat()
    end = (now + timedelta(hours=1)).isoformat()

    cases: List[Tuple[str, Callable[[], Any]]] = [
        ("list_workflows", lambda: sys_db.list_workflows()),
        ("list_workflow_steps", lambda: sys_db.list_workflow_steps(wfid)),
        (
            "get_workflow_aggregates",
            lambda: sys_db.get_workflow_aggregates(
                group_by_status=True, select_count=True
            ),
        ),
        (
            "get_step_aggregates",
            lambda: sys_db.get_step_aggregates(
                group_by_function_name=True, select_count=True
            ),
        ),
        ("get_metrics", lambda: sys_db.get_metrics(start, end)),
        ("get_all_events", lambda: sys_db.get_all_events(wfid)),
        ("get_all_notifications", lambda: sys_db.get_all_notifications(wfid)),
        ("get_all_stream_entries", lambda: sys_db.get_all_stream_entries(wfid)),
        ("list_application_versions", lambda: sys_db.list_application_versions()),
    ]

    captured: List[str] = []
    test_thread = threading.get_ident()

    def before_cursor_execute(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        # Queue pollers share this engine; only this thread's statements are ours.
        if threading.get_ident() == test_thread:
            captured.append(statement)

    for name, call in cases:
        captured.clear()
        event.listen(sys_db.engine, "before_cursor_execute", before_cursor_execute)
        try:
            call()
        finally:
            event.remove(sys_db.engine, "before_cursor_execute", before_cursor_execute)
        assert [s for s in captured if "statement_timeout" in s] == [
            "SET LOCAL statement_timeout = 30000"
        ], name


def test_id_keyed_workflow_lookup_is_not_capped(
    skip_with_sqlite: None, crawlos: CRAWLOS
) -> None:
    """A workflow_ids filter is a primary-key identity read, bounded by the ID list,
    so it takes no cap: a status lookup must not fail the workflow that made it."""
    sys_db = crawlos._sys_db

    @CRAWLOS.workflow()
    def simple_workflow() -> int:
        return 1

    assert simple_workflow() == 1
    wfid = CRAWLOS.list_workflows()[0].workflow_id

    captured: List[str] = []
    test_thread = threading.get_ident()

    def before_cursor_execute(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        if threading.get_ident() == test_thread:
            captured.append(statement)

    cases: List[Tuple[str, Callable[[], Any]]] = [
        ("list_workflows", lambda: sys_db.list_workflows(workflow_ids=[wfid])),
        ("get_workflow_status", lambda: CRAWLOS.get_workflow_status(wfid)),
    ]

    for name, call in cases:
        captured.clear()
        event.listen(sys_db.engine, "before_cursor_execute", before_cursor_execute)
        try:
            assert call() is not None, name
        finally:
            event.remove(sys_db.engine, "before_cursor_execute", before_cursor_execute)
        assert [s for s in captured if "statement_timeout" in s] == [], name


def test_observability_query_timeout_cancels_a_slow_query(
    skip_with_sqlite: None, crawlos: CRAWLOS
) -> None:
    sys_db = _make_sysdb(observability_query_timeout_sec=0.3)
    try:
        with pytest.raises(CRAWLOSQueryTimeoutError):
            with sys_db._observability_query() as c:
                c.execute(sa.text("SELECT pg_sleep(30)"))

        # The cancelled query leaves its connection usable.
        with sys_db.engine.begin() as c:
            assert c.execute(sa.text("SELECT 1")).scalar() == 1
    finally:
        sys_db.destroy()


def test_observability_query_timeout_can_be_disabled(
    skip_with_sqlite: None, crawlos: CRAWLOS
) -> None:
    sys_db = _make_sysdb(observability_query_timeout_sec=0)
    try:
        assert sys_db._observability_query_timeout_ms is None
        with sys_db._observability_query() as c:
            assert c.execute(sa.text("SHOW statement_timeout")).scalar() == "0"
    finally:
        sys_db.destroy()


def test_sub_millisecond_observability_query_timeout_still_caps(
    skip_with_sqlite: None, crawlos: CRAWLOS
) -> None:
    """A sub-millisecond request must floor to 1ms, not truncate to 0, which PostgreSQL
    reads as no timeout at all."""
    sys_db = _make_sysdb(observability_query_timeout_sec=0.0005)
    try:
        assert sys_db._observability_query_timeout_ms == 1
        with sys_db._observability_query() as c:
            assert c.execute(sa.text("SHOW statement_timeout")).scalar() == "1ms"
    finally:
        sys_db.destroy()


def test_configured_observability_query_timeout(
    config: CRAWLOSConfig, cleanup_test_databases: None, skip_with_sqlite: None
) -> None:
    config["observability_query_timeout_sec"] = 5
    try:
        crawlos = CRAWLOS(config=config)
        CRAWLOS.launch()
        assert crawlos._sys_db._observability_query_timeout_ms == 5000
        with crawlos._sys_db._observability_query() as c:
            assert c.execute(sa.text("SHOW statement_timeout")).scalar() == "5s"
    finally:
        CRAWLOS.destroy(destroy_registry=True)


def test_client_observability_query_timeout(
    skip_with_sqlite: None, config: CRAWLOSConfig, crawlos: CRAWLOS
) -> None:
    system_database_url = config["system_database_url"]
    assert system_database_url is not None
    client = CRAWLOSClient(
        system_database_url=system_database_url,
        observability_query_timeout_sec=5,
    )
    try:
        assert client._sys_db._observability_query_timeout_ms == 5000
    finally:
        client.destroy()


def test_observability_queries_still_return_rows(crawlos: CRAWLOS) -> None:
    """The timeout must not disturb a query that finishes inside it."""

    @CRAWLOS.workflow()
    def simple_workflow() -> int:
        return 1

    assert simple_workflow() == 1
    workflows = CRAWLOS.list_workflows()
    assert len(workflows) == 1
    assert CRAWLOS.list_workflow_steps(workflows[0].workflow_id) is not None
