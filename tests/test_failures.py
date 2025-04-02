import datetime
import threading
import time
import uuid

import pytest
import sqlalchemy as sa
from psycopg.errors import SerializationFailure
from sqlalchemy.exc import InvalidRequestError, OperationalError

from crawlos import CRAWLOS, GetWorkflowsInput, Queue, SetWorkflowID
from crawlos._error import (
    CRAWLOSDeadLetterQueueError,
    CRAWLOSException,
    CRAWLOSMaxStepRetriesExceeded,
)
from crawlos._sys_db import WorkflowStatusString

from .conftest import queue_entries_are_cleaned_up


def test_transaction_errors(crawlos: CRAWLOS) -> None:
    retry_counter: int = 0

    @CRAWLOS.transaction()
    def test_retry_transaction(max_retry: int) -> int:
        nonlocal retry_counter
        if retry_counter < max_retry:
            retry_counter += 1
            raise OperationalError(
                "Serialization test error", {}, SerializationFailure()
            )
        return max_retry

    @CRAWLOS.transaction()
    def test_noretry_transaction() -> None:
        nonlocal retry_counter
        retry_counter += 1
        CRAWLOS.sql_session.execute(sa.text("selct abc from c;")).fetchall()

    res = test_retry_transaction(10)
    assert res == 10
    assert retry_counter == 10

    with pytest.raises(Exception) as exc_info:
        test_noretry_transaction()
    assert exc_info.value.orig.sqlstate == "42601"  # type: ignore
    assert retry_counter == 11


def test_invalid_transaction_error(crawlos: CRAWLOS) -> None:
    commit_txn_counter: int = 0
    rollback_txn_counter: int = 0

    @CRAWLOS.transaction()
    def test_commit_transaction() -> None:
        nonlocal commit_txn_counter
        commit_txn_counter += 1
        # Commit shouldn't be allowed to be called in a transaction. The error message should be clear.
        CRAWLOS.sql_session.commit()
        return

    @CRAWLOS.transaction()
    def test_abort_transaction() -> None:
        nonlocal rollback_txn_counter
        rollback_txn_counter += 1
        # Rollback shouldn't be allowed to be called in a transaction. The error message should be clear.
        CRAWLOS.sql_session.rollback()
        return

    # Test OAOO and exception handling
    wfuuid = str(uuid.uuid4())
    with pytest.raises(InvalidRequestError) as exc_info:
        with SetWorkflowID(wfuuid):
            test_commit_transaction()
    assert "Can't operate on closed transaction inside context manager." in str(
        exc_info.value
    )
    print(exc_info.value)

    with pytest.raises(InvalidRequestError) as exc_info:
        with SetWorkflowID(wfuuid):
            test_commit_transaction()
    assert "Can't operate on closed transaction inside context manager." in str(
        exc_info.value
    )

    assert commit_txn_counter == 1

    wfuuid = str(uuid.uuid4())
    with pytest.raises(InvalidRequestError) as exc_info:
        with SetWorkflowID(wfuuid):
            test_abort_transaction()
    assert "Can't operate on closed transaction inside context manager." in str(
        exc_info.value
    )
    print(exc_info.value)

    with pytest.raises(InvalidRequestError) as exc_info:
        with SetWorkflowID(wfuuid):
            test_abort_transaction()
    assert "Can't operate on closed transaction inside context manager." in str(
        exc_info.value
    )
    assert rollback_txn_counter == 1


def test_notification_errors(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def test_send_workflow(dest_uuid: str, topic: str) -> str:
        CRAWLOS.send(dest_uuid, "test1")
        CRAWLOS.send(dest_uuid, "test2", topic=topic)
        CRAWLOS.send(dest_uuid, "test3")
        return dest_uuid

    @CRAWLOS.workflow()
    def test_recv_workflow(topic: str) -> str:
        msg1 = CRAWLOS.recv(topic, timeout_seconds=10)
        msg2 = CRAWLOS.recv(timeout_seconds=10)
        msg3 = CRAWLOS.recv(timeout_seconds=10)
        return "-".join([str(msg1), str(msg2), str(msg3)])

    # Crash the notification connection and make sure send/recv works on time.
    while crawlos._sys_db.notification_conn is None:
        time.sleep(1)
    crawlos._sys_db.notification_conn.close()
    assert crawlos._sys_db.notification_conn.closed == 1

    # Wait for the connection to be re-established
    while crawlos._sys_db.notification_conn.closed != 0:
        time.sleep(1)

    dest_uuid = str("sruuid1")
    with SetWorkflowID(dest_uuid):
        handle = crawlos.start_workflow(test_recv_workflow, "testtopic")
        assert handle.get_workflow_id() == dest_uuid

    send_uuid = str("sruuid2")
    with SetWorkflowID(send_uuid):
        res = test_send_workflow(handle.get_workflow_id(), "testtopic")
        assert res == dest_uuid

    begin_time = time.time()
    assert handle.get_result() == "test2-test1-test3"
    duration = time.time() - begin_time
    assert duration < 3.0


def test_buffer_flush_errors(crawlos: CRAWLOS) -> None:
    @CRAWLOS.transaction()
    def test_transaction(var: str) -> str:
        rows = CRAWLOS.sql_session.execute(sa.text("SELECT 1")).fetchall()
        return var + str(rows[0][0])

    cur_time: str = datetime.datetime.now().isoformat()
    gwi: GetWorkflowsInput = GetWorkflowsInput()
    gwi.start_time = cur_time

    res = test_transaction("bob")
    assert res == "bob1"

    crawlos._sys_db.wait_for_buffer_flush()
    wfs = crawlos._sys_db.get_workflows(gwi)
    assert len(wfs.workflow_uuids) == 1

    # Crash the system database connection and make sure the buffer flush works on time.
    backup_engine = crawlos._sys_db.engine
    crawlos._sys_db.engine = sa.create_engine(
        "postgresql+psycopg://fake:database@localhost/fake_db"
    )

    res = test_transaction("bob")
    assert res == "bob1"

    # Should see some errors in the logs
    time.sleep(2)

    # Switch back to the original good engine.
    crawlos._sys_db.engine = backup_engine

    crawlos._sys_db.wait_for_buffer_flush()
    wfs = crawlos._sys_db.get_workflows(gwi)
    assert len(wfs.workflow_uuids) == 2


def test_dead_letter_queue(crawlos: CRAWLOS) -> None:
    event = threading.Event()
    max_recovery_attempts = 20
    recovery_count = 0

    @CRAWLOS.workflow(max_recovery_attempts=max_recovery_attempts)
    def dead_letter_workflow() -> None:
        nonlocal recovery_count
        recovery_count += 1
        event.wait()

    # Start a workflow that blocks forever
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = CRAWLOS.start_workflow(dead_letter_workflow)

    # Attempt to recover the blocked workflow the maximum number of times
    for i in range(max_recovery_attempts):
        CRAWLOS.recover_pending_workflows()
        assert recovery_count == i + 2

    # Verify an additional attempt (either through recovery or through a direct call) throws a DLQ error
    # and puts the workflow in the DLQ status.
    with pytest.raises(Exception) as exc_info:
        CRAWLOS.recover_pending_workflows()
    assert exc_info.errisinstance(CRAWLOSDeadLetterQueueError)
    assert handle.get_status().status == WorkflowStatusString.RETRIES_EXCEEDED.value
    with pytest.raises(Exception) as exc_info:
        with SetWorkflowID(wfid):
            dead_letter_workflow()
    assert exc_info.errisinstance(CRAWLOSDeadLetterQueueError)

    # Resume the workflow. Verify it returns to PENDING status without error.
    resumed_handle = crawlos.resume_workflow(wfid)
    assert (
        handle.get_status().status
        == resumed_handle.get_status().status
        == WorkflowStatusString.PENDING.value
    )

    # Verify the workflow can recover again without error.
    CRAWLOS.recover_pending_workflows()

    # Complete the blocked workflow
    event.set()
    assert handle.get_result() == resumed_handle.get_result() == None
    crawlos._sys_db.wait_for_buffer_flush()
    assert handle.get_status().status == WorkflowStatusString.SUCCESS.value


def test_wfstatus_invalid(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def regular_workflow() -> str:
        return "done"

    has_executed = False

    @CRAWLOS.workflow()
    def non_deterministic_workflow() -> None:
        nonlocal has_executed
        handle = crawlos.start_workflow(regular_workflow)
        if not has_executed:
            # Mock a scenario where the workflow control flow is changed by an external process
            crawlos.set_event("test_event", "value1")
            has_executed = True
        handle.get_status()
        res = handle.get_result()
        assert res == "done"
        return

    wfuuid = str(uuid.uuid4())
    with SetWorkflowID(wfuuid):
        non_deterministic_workflow()

    with pytest.raises(CRAWLOSException) as exc_info:
        with SetWorkflowID(wfuuid):
            non_deterministic_workflow()
    assert "Hint: Check if your workflow is deterministic." in str(exc_info.value)


def test_step_retries(crawlos: CRAWLOS) -> None:
    step_counter = 0

    queue = Queue("test-queue")
    max_attempts = 2

    @CRAWLOS.step(retries_allowed=True, interval_seconds=0, max_attempts=max_attempts)
    def failing_step() -> None:
        nonlocal step_counter
        step_counter += 1
        raise Exception("fail")

    @CRAWLOS.workflow()
    def failing_workflow() -> None:
        failing_step()

    @CRAWLOS.workflow()
    def enqueue_failing_step() -> None:
        queue.enqueue(failing_step).get_result()

    error_message = f"Step {failing_step.__name__} has exceeded its maximum of {max_attempts} retries"

    # Test calling the step directly
    with pytest.raises(CRAWLOSMaxStepRetriesExceeded) as excinfo:
        failing_step()
    assert error_message in str(excinfo.value)
    assert step_counter == max_attempts

    # Test calling the workflow
    step_counter = 0
    with pytest.raises(CRAWLOSMaxStepRetriesExceeded) as excinfo:
        failing_workflow()
    assert error_message in str(excinfo.value)
    assert step_counter == max_attempts

    # Test enqueueing the step
    step_counter = 0
    handle = queue.enqueue(failing_step)
    with pytest.raises(CRAWLOSMaxStepRetriesExceeded) as excinfo:
        handle.get_result()
    assert error_message in str(excinfo.value)
    assert step_counter == max_attempts

    # Test enqueuing the workflow
    step_counter = 0
    handle = queue.enqueue(failing_workflow)
    with pytest.raises(CRAWLOSMaxStepRetriesExceeded) as excinfo:
        handle.get_result()
    assert error_message in str(excinfo.value)
    assert step_counter == max_attempts

    # Test enqueuing the step from a workflow
    step_counter = 0
    with pytest.raises(CRAWLOSMaxStepRetriesExceeded) as excinfo:
        enqueue_failing_step()
    assert error_message in str(excinfo.value)
    assert step_counter == max_attempts

    assert queue_entries_are_cleaned_up(crawlos)


def test_step_status(crawlos: CRAWLOS) -> None:
    step_counter = 0

    max_attempts = 5

    @CRAWLOS.step(retries_allowed=True, interval_seconds=0, max_attempts=max_attempts)
    def failing_step() -> None:
        nonlocal step_counter
        assert CRAWLOS.step_status.step_id == 1
        assert CRAWLOS.step_status.current_attempt == step_counter
        assert CRAWLOS.step_status.max_attempts == max_attempts
        step_counter += 1
        if step_counter < max_attempts:
            raise Exception("fail")

    @CRAWLOS.workflow()
    def failing_workflow() -> None:
        failing_step()

    assert failing_workflow() == None
    step_counter = 0
    assert failing_step() == None


def test_recovery_during_retries(crawlos: CRAWLOS) -> None:
    step_counter = 0
    start_event = threading.Event()
    blocking_event = threading.Event()

    max_attempts = 3

    @CRAWLOS.step(retries_allowed=True, interval_seconds=0, max_attempts=max_attempts)
    def failing_step() -> None:
        nonlocal step_counter
        step_counter += 1
        if step_counter < max_attempts:
            raise Exception("fail")
        else:
            start_event.set()
            blocking_event.wait()

    @CRAWLOS.workflow()
    def failing_workflow() -> None:
        failing_step()

    handle = CRAWLOS.start_workflow(failing_workflow)
    start_event.wait()
    recovery_handles = CRAWLOS.recover_pending_workflows()
    assert len(recovery_handles) == 1
    blocking_event.set()
    assert handle.get_result() is None
    assert recovery_handles[0].get_result() is None


def test_keyboardinterrupt_during_retries(crawlos: CRAWLOS) -> None:
    # To test the issue raised in issue #260
    raise_interrupt = True

    max_attempts = 3

    @CRAWLOS.step(retries_allowed=True, interval_seconds=0, max_attempts=max_attempts)
    def failing_step() -> None:
        if raise_interrupt:
            raise KeyboardInterrupt

    @CRAWLOS.workflow()
    def failing_workflow() -> str:
        failing_step()
        return CRAWLOS.workflow_id

    with pytest.raises(KeyboardInterrupt):
        failing_workflow()
    raise_interrupt = False
    recovery_handles = CRAWLOS.recover_pending_workflows()
    assert len(recovery_handles) == 1
    assert recovery_handles[0].get_result() == recovery_handles[0].workflow_id
