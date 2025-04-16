import threading
import uuid
from typing import Callable

import pytest

# Public API
from crawlos import CRAWLOS, Queue, SetWorkflowID
from crawlos._crawlos import CRAWLOSConfiguredInstance
from crawlos._error import CRAWLOSWorkflowCancelledError
from crawlos._utils import INTERNAL_QUEUE_NAME
from tests.conftest import queue_entries_are_cleaned_up


def test_cancel_resume(crawlos: CRAWLOS) -> None:
    steps_completed = 0
    workflow_event = threading.Event()
    main_thread_event = threading.Event()
    input = 5

    @CRAWLOS.step()
    def step_one() -> None:
        nonlocal steps_completed
        steps_completed += 1

    @CRAWLOS.step()
    def step_two() -> None:
        nonlocal steps_completed
        steps_completed += 1

    @CRAWLOS.workflow()
    def simple_workflow(x: int) -> int:
        step_one()
        main_thread_event.set()
        workflow_event.wait()
        # A handler like this should not catch CRAWLOSWorkflowCancelledError
        try:
            step_two()
        except Exception:
            raise
        return x

    # Start the workflow and cancel it.
    # Verify it stops after step one but before step two
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = CRAWLOS.start_workflow(simple_workflow, input)
    main_thread_event.wait()
    CRAWLOS.cancel_workflow(wfid)
    workflow_event.set()
    with pytest.raises(CRAWLOSWorkflowCancelledError):
        handle.get_result()
    assert steps_completed == 1

    # Resume the workflow. Verify it completes successfully.
    handle = CRAWLOS.resume_workflow(wfid)
    assert handle.get_result() == input
    assert steps_completed == 2

    # Resume the workflow again. Verify it does not run again.
    handle = CRAWLOS.resume_workflow(wfid)
    assert handle.get_result() == input
    assert steps_completed == 2


def test_cancel_resume_txn(crawlos: CRAWLOS) -> None:
    txn_completed = 0
    workflow_event = threading.Event()
    main_thread_event = threading.Event()
    input = 5

    @CRAWLOS.transaction()
    def txn_one() -> None:
        nonlocal txn_completed
        txn_completed += 1

    @CRAWLOS.transaction()
    def txn_two() -> None:
        nonlocal txn_completed
        txn_completed += 1

    @CRAWLOS.workflow()
    def simple_workflow(x: int) -> int:
        txn_one()
        main_thread_event.set()
        workflow_event.wait()
        txn_two()
        return x

    # Start the workflow and cancel it.
    # Verify it stops after step one but before step two
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = CRAWLOS.start_workflow(simple_workflow, input)
    main_thread_event.wait()
    CRAWLOS.cancel_workflow(wfid)
    workflow_event.set()
    with pytest.raises(CRAWLOSWorkflowCancelledError):
        handle.get_result()
    assert txn_completed == 1

    # Resume the workflow. Verify it completes successfully.
    handle = CRAWLOS.resume_workflow(wfid)
    assert handle.get_result() == input
    assert txn_completed == 2

    # Resume the workflow again. Verify it does not run again.
    handle = CRAWLOS.resume_workflow(wfid)
    assert handle.get_result() == input
    assert txn_completed == 2


def test_cancel_resume_queue(crawlos: CRAWLOS) -> None:
    steps_completed = 0
    workflow_event = threading.Event()
    main_thread_event = threading.Event()
    input = 5

    queue = Queue("test_queue")

    @CRAWLOS.step()
    def step_one() -> None:
        nonlocal steps_completed
        steps_completed += 1

    @CRAWLOS.step()
    def step_two() -> None:
        nonlocal steps_completed
        steps_completed += 1

    @CRAWLOS.workflow()
    def simple_workflow(x: int) -> int:
        step_one()
        main_thread_event.set()
        workflow_event.wait()
        step_two()
        return x

    # Start the workflow and cancel it.
    # Verify it stops after step one but before step two
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = queue.enqueue(simple_workflow, input)
    main_thread_event.wait()
    CRAWLOS.cancel_workflow(wfid)
    workflow_event.set()
    with pytest.raises(Exception):
        handle.get_result()
    assert steps_completed == 1

    # Resume the workflow. Verify it completes successfully.
    handle = CRAWLOS.resume_workflow(wfid)
    assert handle.get_result() == input
    assert steps_completed == 2

    # Resume the workflow again. Verify it does not run again.
    handle = CRAWLOS.resume_workflow(wfid)
    assert handle.get_result() == input
    assert steps_completed == 2

    # Verify nothing is left on any queue
    assert queue_entries_are_cleaned_up(crawlos)


def test_restart(crawlos: CRAWLOS) -> None:
    input = 2
    multiplier = 5

    @CRAWLOS.crawlos_class()
    class TestClass(CRAWLOSConfiguredInstance):

        def __init__(self, multiplier: int) -> None:
            self.multiply: Callable[[int], int] = lambda x: x * multiplier
            super().__init__("test_class")

        @CRAWLOS.workflow()
        def workflow(self, x: int) -> int:
            return self.multiply(x)

        @CRAWLOS.step()
        def step(self, x: int) -> int:
            return self.multiply(x)

    inst = TestClass(multiplier)

    # Start the workflow, let it finish, restart it.
    # Verify it returns the same result with a different workflow ID.
    handle = CRAWLOS.start_workflow(inst.workflow, input)
    assert handle.get_result() == input * multiplier
    forked_handle = CRAWLOS.restart_workflow(handle.workflow_id)
    assert forked_handle.workflow_id != handle.workflow_id
    assert forked_handle.get_result() == input * multiplier

    # Enqueue the workflow, let it finish, restart it.
    # Verify it returns the same result with a different workflow ID and queue.
    queue = Queue("test_queue")
    handle = queue.enqueue(inst.workflow, input)
    assert handle.get_result() == input * multiplier
    forked_handle = CRAWLOS.restart_workflow(handle.workflow_id)
    assert forked_handle.workflow_id != handle.workflow_id
    assert forked_handle.get_status().queue_name == INTERNAL_QUEUE_NAME
    assert forked_handle.get_result() == input * multiplier

    # Enqueue the step, let it finish, restart it.
    # Verify it returns the same result with a different workflow ID and queue.
    handle = queue.enqueue(inst.step, input)
    assert handle.get_result() == input * multiplier
    forked_handle = CRAWLOS.restart_workflow(handle.workflow_id)
    assert forked_handle.workflow_id != handle.workflow_id
    assert forked_handle.get_status().queue_name != handle.get_status().queue_name
    assert forked_handle.get_result() == input * multiplier

    # Verify restarting a nonexistent workflow throws an exception
    with pytest.raises(Exception):
        CRAWLOS.restart_workflow("fake_id")

    # Verify nothing is left on any queue
    assert queue_entries_are_cleaned_up(crawlos)
