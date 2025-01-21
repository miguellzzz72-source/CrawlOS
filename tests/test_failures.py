import datetime
import threading
import time
import uuid

import pytest
import sqlalchemy as sa
from psycopg.errors import SerializationFailure
from sqlalchemy.exc import InvalidRequestError, OperationalError

# Public API
from crawlos import CRAWLOS, GetWorkflowsInput, Queue, SetWorkflowID
from crawlos._error import CRAWLOSDeadLetterQueueError, CRAWLOSException
from crawlos._sys_db import WorkflowStatusString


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

    handle = CRAWLOS.start_workflow(dead_letter_workflow)

    for i in range(max_recovery_attempts):
        CRAWLOS.recover_pending_workflows()
        assert recovery_count == i + 2

    with pytest.raises(Exception) as exc_info:
        CRAWLOS.recover_pending_workflows()
    assert exc_info.errisinstance(CRAWLOSDeadLetterQueueError)
    assert handle.get_status().status == WorkflowStatusString.RETRIES_EXCEEDED.value

    with SetWorkflowID(handle.get_workflow_id()):
        CRAWLOS.start_workflow(dead_letter_workflow)
    assert recovery_count == max_recovery_attempts + 2

    event.set()
    assert handle.get_result() == None
    crawlos._sys_db.wait_for_buffer_flush()
    assert handle.get_status().status == WorkflowStatusString.SUCCESS.value


def test_enqueued_dead_letter_queue(crawlos: CRAWLOS) -> None:
    function_started_event = threading.Event()
    event = threading.Event()
    max_concurrency = 1
    max_recovery_attempts = 10
    recovery_count = 0

    @CRAWLOS.workflow(max_recovery_attempts=max_recovery_attempts)
    def dead_letter_workflow() -> None:
        function_started_event.set()
        nonlocal recovery_count
        recovery_count += 1
        event.wait()

    @CRAWLOS.workflow()
    def regular_workflow() -> None:
        return

    queue = Queue("test_queue", concurrency=max_concurrency)
    handle = queue.enqueue(dead_letter_workflow)
    function_started_event.wait()

    for i in range(max_recovery_attempts):
        CRAWLOS.recover_pending_workflows()
        assert recovery_count == i + 2

    regular_handle = queue.enqueue(regular_workflow)

    with pytest.raises(Exception) as exc_info:
        CRAWLOS.recover_pending_workflows()
    assert exc_info.errisinstance(CRAWLOSDeadLetterQueueError)
    assert handle.get_status().status == WorkflowStatusString.RETRIES_EXCEEDED.value

    assert regular_handle.get_result() == None

    event.set()
    assert handle.get_result() == None
    crawlos._sys_db.wait_for_buffer_flush()
    assert handle.get_status().status == WorkflowStatusString.SUCCESS.value


def test_wfstatus_invalid(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def regular_workflow() -> str:
        return "done"

    has_executed = False

    @CRAWLOS.workflow()
    def non_deterministic_worklow() -> None:
        nonlocal has_executed
        handle = crawlos.start_workflow(regular_workflow)
        if not has_executed:
            # Mock a scenario where the workflow control flow is changed by an external process
            crawlos.set_event("test_event", "value1")
            has_executed = True

        res = handle.get_result()
        assert res == "done"

        handle.get_status()
        return

    wfuuid = str(uuid.uuid4())
    with SetWorkflowID(wfuuid):
        non_deterministic_worklow()

    with pytest.raises(CRAWLOSException) as exc_info:
        with SetWorkflowID(wfuuid):
            non_deterministic_worklow()
    assert "Hint: Check if your workflow is deterministic." in str(exc_info.value)
