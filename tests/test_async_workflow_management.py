import asyncio
import uuid
from typing import List

import pytest

from crawlos import CRAWLOS, Queue, SetWorkflowID
from crawlos._error import CRAWLOSAwaitedWorkflowCancelledError
from crawlos._sys_db import StepInfo, WorkflowStatus
from crawlos._utils import INTERNAL_QUEUE_NAME
from tests.conftest import queue_entries_are_cleaned_up


@pytest.mark.asyncio
async def test_cancel_workflow_async(crawlos: CRAWLOS) -> None:
    """Test async cancel_workflow method."""
    steps_completed = 0
    workflow_event = asyncio.Event()
    main_event = asyncio.Event()
    input_val = 5

    @CRAWLOS.step()
    async def step_one() -> None:
        nonlocal steps_completed
        steps_completed += 1

    @CRAWLOS.step()
    async def step_two() -> None:
        nonlocal steps_completed
        steps_completed += 1

    @CRAWLOS.workflow()
    async def simple_workflow(x: int) -> int:
        await step_one()
        main_event.set()
        await workflow_event.wait()
        await step_two()
        return x

    # Start the workflow and cancel it async
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = await CRAWLOS.start_workflow_async(simple_workflow, input_val)
    await main_event.wait()
    await CRAWLOS.cancel_workflow_async(wfid)
    workflow_event.set()

    with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
        await handle.get_result()
    assert steps_completed == 1


@pytest.mark.asyncio
async def test_resume_workflow_async(crawlos: CRAWLOS) -> None:
    """Test async resume_workflow method."""
    steps_completed = 0
    workflow_event = asyncio.Event()
    main_event = asyncio.Event()
    input_val = 5

    @CRAWLOS.step()
    async def step_one() -> None:
        nonlocal steps_completed
        steps_completed += 1

    @CRAWLOS.step()
    async def step_two() -> None:
        nonlocal steps_completed
        steps_completed += 1

    @CRAWLOS.workflow()
    async def simple_workflow(x: int) -> int:
        await step_one()
        main_event.set()
        await workflow_event.wait()
        await step_two()
        return x

    # Start the workflow and cancel it
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        cancelled_handle = await CRAWLOS.start_workflow_async(simple_workflow, input_val)
    await main_event.wait()
    await CRAWLOS.cancel_workflow_async(wfid)
    workflow_event.set()

    with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
        await cancelled_handle.get_result()
    assert steps_completed == 1

    # Resume the workflow async
    async_handle = await CRAWLOS.resume_workflow_async(wfid)
    assert (await async_handle.get_result()) == input_val
    assert steps_completed == 2

    # The cancelled handle should still work after resumption
    assert (await cancelled_handle.get_result()) == input_val


@pytest.mark.asyncio
async def test_fork_workflow_async(crawlos: CRAWLOS) -> None:
    """Test async fork_workflow method."""
    step_one_count = 0
    step_two_count = 0
    step_three_count = 0

    @CRAWLOS.step()
    async def step_one(x: int) -> int:
        nonlocal step_one_count
        step_one_count += 1
        return x + 1

    @CRAWLOS.step()
    async def step_two(x: int) -> int:
        nonlocal step_two_count
        step_two_count += 1
        return x + 2

    @CRAWLOS.step()
    async def step_three(x: int) -> int:
        nonlocal step_three_count
        step_three_count += 1
        return x + 3

    @CRAWLOS.workflow()
    async def simple_workflow(x: int) -> int:
        return await step_one(x) + await step_two(x) + await step_three(x)

    input_val = 1
    output = 3 * input_val + 6

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = await CRAWLOS.start_workflow_async(simple_workflow, input_val)
        assert await handle.get_result() == output

    assert step_one_count == 1
    assert step_two_count == 1
    assert step_three_count == 1

    # Fork from step 2 async
    forked_handle = await CRAWLOS.fork_workflow_async(wfid, 2)
    assert forked_handle.workflow_id != wfid
    assert (await forked_handle.get_result()) == output

    # Verify step 1 didn't run again, but steps 2 and 3 did
    assert step_one_count == 1
    assert step_two_count == 2
    assert step_three_count == 2


@pytest.mark.asyncio
async def test_list_workflows_async(crawlos: CRAWLOS) -> None:
    """Test async list_workflows method."""
    workflow_ids = []

    @CRAWLOS.workflow()
    async def simple_workflow(x: int) -> int:
        return x

    # Create a few workflows
    for i in range(3):
        wfid = str(uuid.uuid4())
        workflow_ids.append(wfid)
        with SetWorkflowID(wfid):
            handle = await CRAWLOS.start_workflow_async(simple_workflow, i)
            await handle.get_result()

    # List workflows async
    workflows: List[WorkflowStatus] = await CRAWLOS.list_workflows_async()

    # Verify we have at least our workflows
    assert len(workflows) >= 3

    # Verify our workflow IDs are present
    found_ids = {wf.workflow_id for wf in workflows}
    for wfid in workflow_ids:
        assert wfid in found_ids

    # Test filtering by workflow_ids
    filtered_workflows = await CRAWLOS.list_workflows_async(workflow_ids=workflow_ids[:2])
    assert len(filtered_workflows) == 2
    assert all(wf.workflow_id in workflow_ids[:2] for wf in filtered_workflows)


@pytest.mark.asyncio
async def test_list_queued_workflows_async(crawlos: CRAWLOS) -> None:
    """Test async list_queued_workflows method."""
    await CRAWLOS.register_queue_async("test_queue_async")
    workflow_event = asyncio.Event()

    @CRAWLOS.workflow()
    async def blocking_workflow(x: int) -> int:
        await workflow_event.wait()
        return x

    # Enqueue a workflow but don't let it complete yet
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = await CRAWLOS.enqueue_workflow_async(
            "test_queue_async", blocking_workflow, 42
        )

    # List queued workflows async while workflow is still running
    queued_workflows = await CRAWLOS.list_queued_workflows_async(
        queue_name="test_queue_async"
    )

    # Verify our workflow is in the list
    assert len(queued_workflows) >= 1
    assert any(wf.workflow_id == wfid for wf in queued_workflows)

    # Let the workflow complete
    workflow_event.set()
    await handle.get_result()

    assert queue_entries_are_cleaned_up(crawlos)


@pytest.mark.asyncio
async def test_list_workflow_steps_async(crawlos: CRAWLOS) -> None:
    """Test async list_workflow_steps method."""

    @CRAWLOS.step()
    async def step_one(x: int) -> int:
        return x + 1

    @CRAWLOS.step()
    async def step_two(x: int) -> int:
        return x + 2

    @CRAWLOS.workflow()
    async def simple_workflow(x: int) -> int:
        await step_one(x)
        await step_two(x)
        return x

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = await CRAWLOS.start_workflow_async(simple_workflow, 1)
        await handle.get_result()

    # List workflow steps async
    steps: List[StepInfo] = await CRAWLOS.list_workflow_steps_async(wfid)

    # Verify we have the expected steps (steps are returned as dictionaries)
    assert len(steps) >= 2
    step_names = {step["function_name"] for step in steps}
    assert any("step_one" in name for name in step_names)
    assert any("step_two" in name for name in step_names)


@pytest.mark.asyncio
async def test_bulk_async_workflow_management(crawlos: CRAWLOS) -> None:
    """Test that all bulk async workflow management methods work and are checkpointed."""

    @CRAWLOS.workflow()
    async def target_workflow(x: int) -> int:
        return x

    # Create target workflows
    cancel_ids: list[str] = []
    resume_ids: list[str] = []
    delete_ids: list[str] = []
    for i in range(2):
        for ids in [cancel_ids, resume_ids, delete_ids]:
            wfid = str(uuid.uuid4())
            ids.append(wfid)
            with SetWorkflowID(wfid):
                h = await CRAWLOS.start_workflow_async(target_workflow, i)
                await h.get_result()

    # Pick one workflow to fork
    fork_target_id = resume_ids[0]

    @CRAWLOS.workflow()
    async def management_workflow() -> None:
        await CRAWLOS.cancel_workflows_async(cancel_ids)
        handles = await CRAWLOS.resume_workflows_async(resume_ids)
        assert len(handles) == 2
        for i, h in enumerate(handles):
            assert (await h.get_result()) == i
        await CRAWLOS.delete_workflows_async(delete_ids)
        workflows = await CRAWLOS.list_workflows_async(workflow_ids=cancel_ids)
        assert len(workflows) == 2
        for wf in workflows:
            assert wf.workflow_id in cancel_ids
        steps = await CRAWLOS.list_workflow_steps_async(fork_target_id)
        assert isinstance(steps, list)
        forked = await CRAWLOS.fork_workflow_async(fork_target_id, 1)
        assert (await forked.get_result()) == 0

    mgmt_wfid = str(uuid.uuid4())
    with SetWorkflowID(mgmt_wfid):
        handle = await CRAWLOS.start_workflow_async(management_workflow)
    await handle.get_result()

    # Verify the management operations are checkpointed as steps
    steps = await CRAWLOS.list_workflow_steps_async(mgmt_wfid)
    step_names = [step["function_name"] for step in steps]
    assert "CRAWLOS.cancelWorkflow" in step_names
    assert "CRAWLOS.resumeWorkflow" in step_names
    assert "CRAWLOS.deleteWorkflow" in step_names
    assert "CRAWLOS.listWorkflows" in step_names
    assert "CRAWLOS.listWorkflowSteps" in step_names
    assert "CRAWLOS.forkWorkflow" in step_names

    # Verify delete actually took effect
    for did in delete_ids:
        assert await CRAWLOS.get_workflow_status_async(did) is None

    assert queue_entries_are_cleaned_up(crawlos)
