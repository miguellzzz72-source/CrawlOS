import threading
import time
import uuid
from typing import Any, Optional

import pytest
import sqlalchemy as sa
from sqlalchemy import event as sa_event

from crawlos import (
    CRAWLOS,
    CRAWLOSClient,
    Queue,
    SetEnqueueOptions,
    SetWorkflowID,
    WorkflowHandle,
)
from crawlos._error import (
    CRAWLOSAwaitedWorkflowCancelledError,
    CRAWLOSAwaitedWorkflowMaxRecoveryAttemptsExceeded,
    CRAWLOSNonExistentWorkflowError,
    CRAWLOSWorkflowCancelledError,
)
from crawlos._schemas.application_database import ApplicationSchema
from crawlos._schemas.system_database import SystemSchema
from crawlos._serialization import (
    deserialize_value,
    serialize_exception,
    serialize_value_as,
)
from crawlos._utils import INTERNAL_QUEUE_NAME, GlobalParams
from crawlos._workflow_commands import garbage_collect, global_timeout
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
        cancelled_handle = CRAWLOS.start_workflow(simple_workflow, input)
    main_thread_event.wait()
    CRAWLOS.cancel_workflow(wfid)
    workflow_event.set()
    with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
        cancelled_handle.get_result()
    assert steps_completed == 1

    # Resume the workflow. Verify it completes successfully.
    handle = CRAWLOS.resume_workflow(wfid)
    assert handle.get_status().app_version == CRAWLOS.application_version
    assert handle.get_status().queue_name == INTERNAL_QUEUE_NAME
    assert handle.get_result() == input
    assert steps_completed == 2

    # The original handle should also retrieve the correct result
    assert cancelled_handle.get_result() == input

    # Resume the workflow again. Verify it does not run again.
    handle = CRAWLOS.resume_workflow(wfid)
    assert handle.get_result() == input
    assert steps_completed == 2

    assert queue_entries_are_cleaned_up(crawlos)


def test_active_id_released_before_outcome_write(crawlos: CRAWLOS) -> None:
    # The executor's active-workflow-ID entry must be released BEFORE the
    # terminal outcome write becomes durable. Otherwise: run 1's stale write is
    # in flight, a client observes CANCELLED and resumes, this same executor
    # dequeues the resumed workflow, but the dispatch finds the stale active-ID
    # entry, takes the non-owner path, and waits forever on a row nobody is
    # executing.
    runs = 0
    entered = threading.Event()
    release_workflow = threading.Event()
    parked = threading.Event()
    release_stale_write = threading.Event()
    second_run_done = threading.Event()

    @CRAWLOS.workflow()
    def blocking_workflow() -> str:
        nonlocal runs
        runs += 1
        if runs == 1:
            entered.set()
            assert release_workflow.wait(timeout=30)
            return ""
        second_run_done.set()
        return "completed"

    wfid = str(uuid.uuid4())

    # Park run 1's terminal outcome write, holding open the window between the
    # function returning and its outcome becoming durable.
    original_update_outcome = crawlos._sys_db.update_workflow_outcome
    parked_once = threading.Event()

    def parking_update_outcome(
        workflow_id: str, status: Any, *, output: Any = None, error: Any = None
    ) -> bool:
        if workflow_id == wfid and not parked_once.is_set():
            parked_once.set()
            parked.set()
            assert release_stale_write.wait(timeout=30)
        return original_update_outcome(workflow_id, status, output=output, error=error)

    crawlos._sys_db.update_workflow_outcome = parking_update_outcome  # type: ignore[method-assign]

    try:
        with SetWorkflowID(wfid):
            CRAWLOS.start_workflow(blocking_workflow)
        assert entered.wait(timeout=15)

        CRAWLOS.cancel_workflow(wfid)

        # Run 1 returns; its stale outcome write parks. The active-ID entry
        # must already be released at this point.
        release_workflow.set()
        assert parked.wait(timeout=15)
        assert CRAWLOS.get_workflow_status(wfid).status == "CANCELLED"  # type: ignore[union-attr]

        resumed_handle = CRAWLOS.resume_workflow(wfid)

        # While the stale write is still parked, the resumed workflow must be
        # dequeued and executed by this same executor.
        assert second_run_done.wait(
            timeout=15
        ), "resumed dispatch was blocked by a stale active workflow ID"

        assert resumed_handle.get_result() == "completed"
        assert runs == 2
    finally:
        release_stale_write.set()
        crawlos._sys_db.update_workflow_outcome = original_update_outcome  # type: ignore[method-assign]

    assert queue_entries_are_cleaned_up(crawlos)


def test_cancel_after_final_step(crawlos: CRAWLOS) -> None:
    # A workflow cancelled after its final step completes (but before it
    # finishes) must not be able to complete successfully. CANCELLED is terminal.
    steps_completed = 0
    workflow_event = threading.Event()
    main_thread_event = threading.Event()
    input = 5

    @CRAWLOS.step()
    def step_one() -> None:
        nonlocal steps_completed
        steps_completed += 1

    @CRAWLOS.workflow()
    def simple_workflow(x: int) -> int:
        # The only step runs and records its output...
        step_one()
        # ...then the workflow is cancelled before it returns.
        main_thread_event.set()
        workflow_event.wait()
        return x

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        cancelled_handle = CRAWLOS.start_workflow(simple_workflow, input)
    main_thread_event.wait()
    CRAWLOS.cancel_workflow(wfid)
    workflow_event.set()

    # The workflow must not complete successfully.
    with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
        cancelled_handle.get_result()
    assert steps_completed == 1
    assert CRAWLOS.get_workflow_status(wfid).status == "CANCELLED"  # type: ignore[union-attr]

    # Resuming it should let it complete successfully.
    handle = CRAWLOS.resume_workflow(wfid)
    assert handle.get_result() == input
    assert CRAWLOS.get_workflow_status(wfid).status == "SUCCESS"  # type: ignore[union-attr]
    assert steps_completed == 1  # step_one was already recorded, not re-run

    assert queue_entries_are_cleaned_up(crawlos)


def test_workflow_outcome_is_owned_by_the_pending_row(crawlos: CRAWLOS) -> None:
    # A run may record its outcome only while its workflow_status row is still
    # PENDING: that row is what says "this run is what the workflow is doing".
    # Every other status means the run lost ownership (a concurrent resume
    # re-enqueued it, a recovery raced it, it was cancelled or dead-lettered)
    # and the recorded outcome, not the one the run computed, is the workflow's
    # outcome.

    # Each run blocks until the test has rewritten its row, then returns a
    # result the test can tell apart from anything recorded out-of-band.
    controls: dict[str, tuple[threading.Event, threading.Event]] = {}

    @CRAWLOS.workflow()
    def blocked_workflow(wfid: str) -> str:
        started, release = controls[wfid]
        started.set()
        assert release.wait(timeout=30)
        return "own-result"

    # Stands in for a run that observes its own cancellation mid-flight: the
    # cancellation is raised only after the test has rewritten the row.
    @CRAWLOS.workflow()
    def self_cancelling_workflow(wfid: str) -> str:
        started, release = controls[wfid]
        started.set()
        assert release.wait(timeout=30)
        raise CRAWLOSWorkflowCancelledError(f"workflow {wfid} observed cancellation")

    def start_blocked_run(
        workflow: Any = blocked_workflow,
    ) -> tuple[WorkflowHandle[str], threading.Event]:
        """Start a run and return once it is blocked inside the workflow
        function, with its row PENDING."""
        wfid = f"outcome-ownership-{uuid.uuid4()}"
        started, release = threading.Event(), threading.Event()
        controls[wfid] = (started, release)
        with SetWorkflowID(wfid):
            handle = CRAWLOS.start_workflow(workflow, wfid)
        assert started.wait(timeout=15), "the workflow never started"
        return handle, release

    def encode_output(value: str) -> str:
        serval, _ = serialize_value_as(value, None, crawlos._serializer)
        assert serval is not None
        return serval

    def rewrite_row(
        wfid: str,
        status: str,
        output: Any = None,
        error: Any = None,
    ) -> None:
        """Take the row away from the blocked run, standing in for the
        concurrent resume/recovery/cancel that would do it in production."""
        with crawlos._sys_db.engine.begin() as c:
            c.execute(
                sa.update(SystemSchema.workflow_status)
                .values(status=status)
                .where(SystemSchema.workflow_status.c.workflow_uuid == wfid)
            )
            if output is None and error is None:
                return
            # Record the payload where a real recorder puts it, not in the
            # legacy columns: the run must lose to the payload table itself.
            c.execute(
                crawlos._sys_db.dialect.insert(SystemSchema.workflow_output)
                .values(
                    workflow_uuid=wfid,
                    output=output,
                    error=error,
                )
                .on_conflict_do_update(
                    index_elements=["workflow_uuid"],
                    set_={"output": output, "error": error},
                )
            )

    def read_row(wfid: str) -> Any:
        with crawlos._sys_db.engine.begin() as c:
            return c.execute(
                sa.select(
                    SystemSchema.workflow_status.c.status,
                    SystemSchema.workflow_output.c.output,
                    SystemSchema.workflow_status.c.serialization,
                )
                .select_from(
                    SystemSchema.workflow_status.outerjoin(
                        SystemSchema.workflow_output,
                        SystemSchema.workflow_status.c.workflow_uuid
                        == SystemSchema.workflow_output.c.workflow_uuid,
                    )
                )
                .where(SystemSchema.workflow_status.c.workflow_uuid == wfid)
            ).fetchone()

    # 1. A recorded success supersedes the run's own result.
    handle, release = start_blocked_run()
    rewrite_row(
        handle.workflow_id, "SUCCESS", output=encode_output("recorded-elsewhere")
    )
    release.set()
    assert (
        handle.get_result() == "recorded-elsewhere"
    ), "the run must report the recorded output, not its own"
    row = read_row(handle.workflow_id)
    assert row[0] == "SUCCESS"
    assert (
        deserialize_value(row[1], row[2], crawlos._serializer) == "recorded-elsewhere"
    ), "the recorded output must not be overwritten"

    # 2. A recorded error supersedes the run's own result.
    handle, release = start_blocked_run()
    recorded_error, _ = serialize_exception(
        Exception("recorded failure"), None, crawlos._serializer
    )
    rewrite_row(handle.workflow_id, "ERROR", error=recorded_error)
    release.set()
    with pytest.raises(Exception, match="recorded failure"):
        handle.get_result()
    assert read_row(handle.workflow_id)[0] == "ERROR"

    # 3. A non-terminal row parks the run until an outcome is recorded.
    # ENQUEUED with no queue name: nothing dequeues it, so the run stays parked
    # until this test records the outcome itself.
    handle, release = start_blocked_run()
    parked_wfid = handle.workflow_id
    rewrite_row(parked_wfid, "ENQUEUED")
    release.set()

    parked_outcome: dict[str, Any] = {}
    done = threading.Event()

    def get_parked_result() -> None:
        try:
            parked_outcome["result"] = handle.get_result()
        except Exception as e:
            parked_outcome["error"] = e
        done.set()

    threading.Thread(target=get_parked_result, daemon=True).start()

    # The run releases its active-workflow-ID entry immediately before it tries
    # to record its outcome. Waiting for that makes the check below assert that
    # the run parked, rather than merely that it had not gotten around to the
    # write yet.
    deadline = time.time() + 30
    while parked_wfid in crawlos._active_workflows_set.activeList():
        assert time.time() < deadline, "the run never reached its outcome write"
        time.sleep(0.01)
    assert not done.wait(
        timeout=2
    ), f"the run must wait for the owning execution, got {parked_outcome}"

    rewrite_row(parked_wfid, "SUCCESS", output=encode_output("recorded-by-owner"))
    assert done.wait(timeout=30), "the parked run did not pick up the recorded outcome"
    assert (
        parked_outcome.get("result") == "recorded-by-owner"
    ), f"the run must report the recorded output, not its own: {parked_outcome}"

    # 4. A dead-lettered row fails the run with the DLQ error.
    handle, release = start_blocked_run()
    rewrite_row(handle.workflow_id, "MAX_RECOVERY_ATTEMPTS_EXCEEDED")
    release.set()
    with pytest.raises(CRAWLOSAwaitedWorkflowMaxRecoveryAttemptsExceeded):
        handle.get_result()
    row = read_row(handle.workflow_id)
    assert row[0] == "MAX_RECOVERY_ATTEMPTS_EXCEEDED"
    assert row[1] is None, "the refused outcome must not record an output"

    # 5. A deleted row fails the run with the non-existent-workflow error.
    handle, release = start_blocked_run()
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.delete(SystemSchema.workflow_status).where(
                SystemSchema.workflow_status.c.workflow_uuid == handle.workflow_id
            )
        )
    # The guarded UPDATE is a single statement: on a missing row it reports
    # not-landed rather than raising. It is the parked await, told the row must
    # already exist, that detects the deletion and raises.
    assert not crawlos._sys_db.update_workflow_outcome(
        handle.workflow_id, "SUCCESS", output=encode_output("never-lands")
    )
    with pytest.raises(CRAWLOSNonExistentWorkflowError):
        crawlos._sys_db.await_workflow_result(
            handle.workflow_id, polling_interval=0.01, fail_if_missing=True
        )
    release.set()
    with pytest.raises(CRAWLOSNonExistentWorkflowError):
        handle.get_result()

    # 6. A run that observes its own cancellation adopts the recorded outcome
    # rather than trusting its local view: here a concurrent "resume" already
    # rewrote the row to SUCCESS, so the handle reports that outcome instead of
    # a cancellation that is no longer the workflow's state.
    handle, release = start_blocked_run(self_cancelling_workflow)
    rewrite_row(
        handle.workflow_id, "SUCCESS", output=encode_output("recorded-after-cancel")
    )
    release.set()
    assert (
        handle.get_result() == "recorded-after-cancel"
    ), "the run must adopt the recorded outcome, not report its cancellation"

    # ... and when the row is genuinely CANCELLED, the handle still reports the
    # awaited-cancelled error, as before.
    handle, release = start_blocked_run(self_cancelling_workflow)
    rewrite_row(handle.workflow_id, "CANCELLED")
    release.set()
    with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
        handle.get_result()
    assert read_row(handle.workflow_id)[0] == "CANCELLED"


def test_delete_workflow(crawlos: CRAWLOS) -> None:
    @CRAWLOS.transaction()
    def txn(x: int) -> int:
        CRAWLOS.sql_session.execute(sa.text("SELECT 1")).fetchall()
        return x

    @CRAWLOS.workflow()
    def child_workflow(x: int) -> int:
        txn(x)
        return x * 2

    @CRAWLOS.workflow()
    def parent_workflow(x: int) -> int:
        child_handle = CRAWLOS.start_workflow(child_workflow, x)
        return child_handle.get_result()

    # Run the parent workflow which starts a child workflow
    parent_wfid = str(uuid.uuid4())
    with SetWorkflowID(parent_wfid):
        result = parent_workflow(5)
    assert result == 10

    # Get the child workflow ID
    children = crawlos._sys_db.get_workflow_children(parent_wfid)
    assert len(children) == 1
    child_wfid = children[0]

    # Verify both workflows exist
    assert CRAWLOS.get_workflow_status(parent_wfid) is not None
    assert CRAWLOS.get_workflow_status(child_wfid) is not None

    # Verify transaction outputs exist for the child workflow
    assert crawlos._app_db
    with crawlos._app_db.engine.begin() as c:
        rows = c.execute(
            sa.select(ApplicationSchema.transaction_outputs.c.workflow_uuid).where(
                ApplicationSchema.transaction_outputs.c.workflow_uuid == child_wfid
            )
        ).all()
        assert len(rows) == 1

    # Delete without delete_children - only parent should be deleted
    CRAWLOS.delete_workflow(parent_wfid, delete_children=False)
    assert CRAWLOS.get_workflow_status(parent_wfid) is None
    assert CRAWLOS.get_workflow_status(child_wfid) is not None

    # Run again to test delete_children=True
    parent_wfid2 = str(uuid.uuid4())
    with SetWorkflowID(parent_wfid2):
        result = parent_workflow(7)
    assert result == 14

    children2 = crawlos._sys_db.get_workflow_children(parent_wfid2)
    assert len(children2) == 1
    child_wfid2 = children2[0]

    # Verify both workflows exist
    assert CRAWLOS.get_workflow_status(parent_wfid2) is not None
    assert CRAWLOS.get_workflow_status(child_wfid2) is not None

    # Delete with delete_children=True - both should be deleted
    CRAWLOS.delete_workflow(parent_wfid2, delete_children=True)
    assert CRAWLOS.get_workflow_status(parent_wfid2) is None
    assert CRAWLOS.get_workflow_status(child_wfid2) is None

    # Verify transaction outputs are deleted for child
    with crawlos._app_db.engine.begin() as c:
        rows = c.execute(
            sa.select(ApplicationSchema.transaction_outputs.c.workflow_uuid).where(
                ApplicationSchema.transaction_outputs.c.workflow_uuid == child_wfid2
            )
        ).all()
        assert len(rows) == 0

    # Verify deleting a non-existent workflow doesn't error
    CRAWLOS.delete_workflow(parent_wfid2, delete_children=False)


def test_bulk_cancel(crawlos: CRAWLOS) -> None:
    steps_completed = 0
    workflow_events: dict[str, threading.Event] = {}
    main_events: dict[str, threading.Event] = {}

    @CRAWLOS.step()
    def step_one() -> None:
        nonlocal steps_completed
        steps_completed += 1

    @CRAWLOS.step()
    def step_two() -> None:
        nonlocal steps_completed
        steps_completed += 1

    @CRAWLOS.workflow()
    def blocking_workflow() -> str:
        wfid = CRAWLOS.workflow_id
        assert wfid is not None
        step_one()
        main_events[wfid].set()
        workflow_events[wfid].wait()
        step_two()
        return wfid

    # Start three workflows, wait for each to reach its blocking point
    wfids: list[str] = []
    handles = []
    for _ in range(3):
        wfid = str(uuid.uuid4())
        wfids.append(wfid)
        workflow_events[wfid] = threading.Event()
        main_events[wfid] = threading.Event()
        with SetWorkflowID(wfid):
            handles.append(CRAWLOS.start_workflow(blocking_workflow))
        main_events[wfid].wait()

    assert steps_completed == 3

    # Bulk cancel all three workflows at once
    CRAWLOS.cancel_workflows(wfids)

    # Release all workflows so they can observe cancellation
    for evt in workflow_events.values():
        evt.set()

    for handle in handles:
        with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
            handle.get_result()

    # step_two should not have run for any workflow
    assert steps_completed == 3

    assert queue_entries_are_cleaned_up(crawlos)


def test_cancel_workflow_children(crawlos: CRAWLOS) -> None:
    # Build a three-level tree: parent -> child -> grandchild, each blocking.
    parent_id = str(uuid.uuid4())
    child_id = str(uuid.uuid4())
    grandchild_id = str(uuid.uuid4())
    ids = [parent_id, child_id, grandchild_id]

    workflow_events: dict[str, threading.Event] = {i: threading.Event() for i in ids}
    main_events: dict[str, threading.Event] = {i: threading.Event() for i in ids}

    @CRAWLOS.step()
    def noop() -> None:
        pass

    @CRAWLOS.workflow()
    def grandchild_workflow() -> str:
        wfid = CRAWLOS.workflow_id
        assert wfid is not None
        main_events[wfid].set()
        workflow_events[wfid].wait()
        # A step after the wait so the workflow observes its cancellation.
        noop()
        return wfid

    @CRAWLOS.workflow()
    def child_workflow() -> str:
        wfid = CRAWLOS.workflow_id
        assert wfid is not None
        with SetWorkflowID(grandchild_id):
            CRAWLOS.start_workflow(grandchild_workflow)
        main_events[wfid].set()
        workflow_events[wfid].wait()
        noop()
        return wfid

    @CRAWLOS.workflow()
    def parent_workflow() -> str:
        wfid = CRAWLOS.workflow_id
        assert wfid is not None
        with SetWorkflowID(child_id):
            CRAWLOS.start_workflow(child_workflow)
        main_events[wfid].set()
        workflow_events[wfid].wait()
        noop()
        return wfid

    with SetWorkflowID(parent_id):
        parent_handle = CRAWLOS.start_workflow(parent_workflow)

    # Wait until the whole tree is running and blocked
    for i in ids:
        main_events[i].wait()

    # The cascade should discover the full descendant tree
    assert set(crawlos._sys_db.get_workflow_children(parent_id)) == {
        child_id,
        grandchild_id,
    }

    # Cancelling without cancel_children only affects the parent
    CRAWLOS.cancel_workflow(parent_id, cancel_children=False)
    assert CRAWLOS.get_workflow_status(parent_id).status == "CANCELLED"  # type: ignore[union-attr]
    assert CRAWLOS.get_workflow_status(child_id).status != "CANCELLED"  # type: ignore[union-attr]
    assert CRAWLOS.get_workflow_status(grandchild_id).status != "CANCELLED"  # type: ignore[union-attr]

    # Cancelling with cancel_children cancels the entire subtree
    CRAWLOS.cancel_workflow(parent_id, cancel_children=True)
    for i in ids:
        status = CRAWLOS.get_workflow_status(i)
        assert status is not None
        assert status.status == "CANCELLED"

    # Release the workflows so they observe the cancellation and threads exit
    for evt in workflow_events.values():
        evt.set()

    with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
        parent_handle.get_result()

    assert queue_entries_are_cleaned_up(crawlos)


def test_bulk_resume(crawlos: CRAWLOS) -> None:
    steps_completed = 0
    workflow_events: dict[str, threading.Event] = {}
    main_events: dict[str, threading.Event] = {}

    @CRAWLOS.step()
    def step_one() -> None:
        nonlocal steps_completed
        steps_completed += 1

    @CRAWLOS.step()
    def step_two() -> None:
        nonlocal steps_completed
        steps_completed += 1

    @CRAWLOS.workflow()
    def blocking_workflow(x: int) -> int:
        wfid = CRAWLOS.workflow_id
        assert wfid is not None
        step_one()
        main_events[wfid].set()
        workflow_events[wfid].wait()
        step_two()
        return x

    # Start three workflows and cancel them
    wfids: list[str] = []
    handles = []
    for i in range(3):
        wfid = str(uuid.uuid4())
        wfids.append(wfid)
        workflow_events[wfid] = threading.Event()
        main_events[wfid] = threading.Event()
        with SetWorkflowID(wfid):
            handles.append(CRAWLOS.start_workflow(blocking_workflow, i))
        main_events[wfid].wait()

    assert steps_completed == 3

    CRAWLOS.cancel_workflows(wfids)
    for evt in workflow_events.values():
        evt.set()
    for handle in handles:
        with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
            handle.get_result()
    assert steps_completed == 3

    # Bulk resume all three workflows
    resumed_handles = CRAWLOS.resume_workflows(wfids)
    assert len(resumed_handles) == 3
    for i, handle in enumerate(resumed_handles):
        assert handle.get_result() == i
    assert steps_completed == 6

    assert queue_entries_are_cleaned_up(crawlos)


def test_resume_nonexistent_workflow(crawlos: CRAWLOS, client: CRAWLOSClient) -> None:
    @CRAWLOS.workflow()
    def simple_workflow(x: int) -> int:
        return x

    missing_id = str(uuid.uuid4())

    # Resuming a missing ID must fail, not return a handle whose get_result() polls forever
    with pytest.raises(CRAWLOSNonExistentWorkflowError):
        CRAWLOS.resume_workflow(missing_id)
    with pytest.raises(CRAWLOSNonExistentWorkflowError):
        client.resume_workflow(missing_id)

    # Resuming a workflow that exists but already completed is still a legal no-op
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert simple_workflow(5) == 5
    assert CRAWLOS.resume_workflow(wfid).get_result() == 5

    # A bulk resume containing a missing ID is all-or-nothing: nothing is re-enqueued
    with pytest.raises(CRAWLOSNonExistentWorkflowError):
        CRAWLOS.resume_workflows([wfid, missing_id])
    status = CRAWLOS.get_workflow_status(wfid)
    assert status is not None and status.status == "SUCCESS"

    assert queue_entries_are_cleaned_up(crawlos)


@pytest.mark.asyncio
async def test_resume_nonexistent_workflow_async(crawlos: CRAWLOS) -> None:
    missing_id = str(uuid.uuid4())

    with pytest.raises(CRAWLOSNonExistentWorkflowError):
        await CRAWLOS.resume_workflow_async(missing_id)
    with pytest.raises(CRAWLOSNonExistentWorkflowError):
        await CRAWLOS.resume_workflows_async([missing_id])


def test_fork_nonexistent_workflow(crawlos: CRAWLOS, client: CRAWLOSClient) -> None:
    missing_id = str(uuid.uuid4())

    with pytest.raises(CRAWLOSNonExistentWorkflowError):
        CRAWLOS.fork_workflow(missing_id, 1)
    with pytest.raises(CRAWLOSNonExistentWorkflowError):
        client.fork_workflow(missing_id, 1)


def test_bulk_delete(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def simple_workflow(x: int) -> int:
        return x

    # Run three workflows
    wfids: list[str] = []
    for i in range(3):
        wfid = str(uuid.uuid4())
        wfids.append(wfid)
        with SetWorkflowID(wfid):
            assert simple_workflow(i) == i

    # Verify all exist
    for wfid in wfids:
        assert CRAWLOS.get_workflow_status(wfid) is not None

    # Bulk delete all three
    CRAWLOS.delete_workflows(wfids)

    # Verify all are gone
    for wfid in wfids:
        assert CRAWLOS.get_workflow_status(wfid) is None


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
    with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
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

    CRAWLOS.register_queue("test_queue")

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
        handle = CRAWLOS.enqueue_workflow("test_queue", simple_workflow, input)
    main_thread_event.wait()
    CRAWLOS.cancel_workflow(wfid)
    workflow_event.set()
    with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
        handle.get_result()
    assert steps_completed == 1
    assert CRAWLOS.get_workflow_status(wfid).status == "CANCELLED"  # type: ignore[union-attr]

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


def test_fork_steps(
    crawlos: CRAWLOS,
) -> None:

    stepOneCount = 0
    stepTwoCount = 0
    stepThreeCount = 0
    stepFourCount = 0
    stepFiveCount = 0

    @CRAWLOS.workflow()
    def simple_workflow(x: int) -> int:
        return stepOne(x) + stepTwo(x) + stepThree(x) + stepFour(x) + stepFive(x)

    @CRAWLOS.step()
    def stepOne(x: int) -> int:
        nonlocal stepOneCount
        stepOneCount += 1
        return x + 1

    @CRAWLOS.step()
    def stepTwo(x: int) -> int:
        nonlocal stepTwoCount
        stepTwoCount += 1
        return x + 2

    @CRAWLOS.step()
    def stepThree(x: int) -> int:
        nonlocal stepThreeCount
        stepThreeCount += 1
        return x + 3

    @CRAWLOS.step()
    def stepFour(x: int) -> int:
        nonlocal stepFourCount
        stepFourCount += 1
        return x + 4

    @CRAWLOS.step()
    def stepFive(x: int) -> int:
        nonlocal stepFiveCount
        stepFiveCount += 1
        return x + 5

    input = 1
    output = 5 * input + 15

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert simple_workflow(input) == output

    assert stepOneCount == 1
    assert stepTwoCount == 1
    assert stepThreeCount == 1
    assert stepFourCount == 1
    assert stepFiveCount == 1

    fork_id = str(uuid.uuid4())
    with SetWorkflowID(fork_id):
        forked_handle = CRAWLOS.fork_workflow(wfid, 3)
    assert forked_handle.workflow_id == fork_id
    app_version = forked_handle.get_status().app_version
    assert app_version is None or app_version == CRAWLOS.application_version
    assert forked_handle.get_status().forked_from == wfid
    assert forked_handle.get_result() == output

    assert stepOneCount == 1
    assert stepTwoCount == 1
    assert stepThreeCount == 2
    assert stepFourCount == 2
    assert stepFiveCount == 2

    forked_handle = CRAWLOS.fork_workflow(wfid, 5)
    fork_id_2 = forked_handle.workflow_id
    assert forked_handle.workflow_id != wfid
    assert forked_handle.get_status().forked_from == wfid
    assert forked_handle.get_result() == output

    assert stepOneCount == 1
    assert stepTwoCount == 1
    assert stepThreeCount == 2
    assert stepFourCount == 2
    assert stepFiveCount == 3

    forked_handle = CRAWLOS.fork_workflow(wfid, 1)
    fork_id_3 = forked_handle.workflow_id
    assert forked_handle.workflow_id != wfid
    assert forked_handle.get_status().forked_from == wfid
    assert forked_handle.get_result() == output

    assert stepOneCount == 2
    assert stepTwoCount == 2
    assert stepThreeCount == 3
    assert stepFourCount == 3
    assert stepFiveCount == 4

    forks = CRAWLOS.list_workflows(forked_from=wfid)
    assert len(forks) == 3
    assert [f.workflow_id for f in forks] == [fork_id, fork_id_2, fork_id_3]

    # The original workflow should be marked as having been forked from.
    original_status = CRAWLOS.get_workflow_status(wfid)
    assert original_status is not None
    assert original_status.was_forked_from is True
    # Forked workflows are not themselves forked from.
    for fork in forks:
        assert fork.was_forked_from is False

    # Filter by was_forked_from=True returns only the original; False returns only the forks.
    forked_from_workflows = CRAWLOS.list_workflows(was_forked_from=True)
    assert len(forked_from_workflows) == 1
    assert forked_from_workflows[0].workflow_id == wfid
    not_forked_from_workflows = CRAWLOS.list_workflows(was_forked_from=False)
    assert {w.workflow_id for w in not_forked_from_workflows} == {
        fork_id,
        fork_id_2,
        fork_id_3,
    }


def test_restart_fromsteps_transactionsonly(
    crawlos: CRAWLOS,
) -> None:

    trOneCount = 0
    trTwoCount = 0
    trThreeCount = 0
    trFourCount = 0
    trFiveCount = 0

    @CRAWLOS.workflow()
    def simple_workflow() -> None:
        trOne()
        trTwo()
        trThree()
        trFour()
        trFive()
        return

    @CRAWLOS.transaction()
    def trOne() -> None:
        nonlocal trOneCount
        trOneCount += 1
        return

    @CRAWLOS.transaction()
    def trTwo() -> None:
        nonlocal trTwoCount
        trTwoCount += 1
        return

    @CRAWLOS.transaction()
    def trThree() -> None:
        nonlocal trThreeCount
        trThreeCount += 1
        return

    @CRAWLOS.transaction()
    def trFour() -> None:
        nonlocal trFourCount
        trFourCount += 1
        return

    @CRAWLOS.transaction()
    def trFive() -> None:
        nonlocal trFiveCount
        trFiveCount += 1
        return

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        simple_workflow()

    assert trOneCount == 1
    assert trTwoCount == 1
    assert trThreeCount == 1
    assert trFourCount == 1
    assert trFiveCount == 1

    forked_handle = CRAWLOS.fork_workflow(wfid, 2)
    assert forked_handle.workflow_id != wfid
    fork_id_one = forked_handle.workflow_id
    forked_handle.get_result()

    assert trOneCount == 1
    assert trTwoCount == 2
    assert trThreeCount == 2
    assert trFourCount == 2
    assert trFiveCount == 2

    forked_handle = CRAWLOS.fork_workflow(wfid, 4)
    assert forked_handle.workflow_id != wfid
    fork_id_two = forked_handle.workflow_id
    forked_handle.get_result()

    assert trOneCount == 1
    assert trTwoCount == 2
    assert trThreeCount == 2
    assert trFourCount == 3
    assert trFiveCount == 3

    forked_handle = CRAWLOS.fork_workflow(wfid, 1)
    assert forked_handle.workflow_id != wfid
    fork_id_three = forked_handle.workflow_id
    forked_handle.get_result()

    assert trOneCount == 2
    assert trTwoCount == 3
    assert trThreeCount == 3
    assert trFourCount == 4
    assert trFiveCount == 4


def test_restart_fromsteps_steps_tr(
    crawlos: CRAWLOS,
) -> None:

    trOneCount = 0
    stepTwoCount = 0
    trThreeCount = 0
    stepFourCount = 0
    trFiveCount = 0

    @CRAWLOS.workflow()
    def simple_workflow() -> None:
        trOne()
        stepTwo()
        trThree()
        stepFour()
        trFive()
        return

    @CRAWLOS.transaction()
    def trOne() -> None:
        nonlocal trOneCount
        trOneCount += 1
        return

    @CRAWLOS.step()
    def stepTwo() -> None:
        nonlocal stepTwoCount
        stepTwoCount += 1
        return

    @CRAWLOS.transaction()
    def trThree() -> None:
        nonlocal trThreeCount
        trThreeCount += 1
        return

    @CRAWLOS.step()
    def stepFour() -> None:
        nonlocal stepFourCount
        stepFourCount += 1
        return

    @CRAWLOS.transaction()
    def trFive() -> None:
        nonlocal trFiveCount
        trFiveCount += 1
        return

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        simple_workflow()

    assert trOneCount == 1
    assert stepTwoCount == 1
    assert trThreeCount == 1
    assert stepFourCount == 1
    assert trFiveCount == 1

    forked_handle = CRAWLOS.fork_workflow(wfid, 3)
    assert forked_handle.workflow_id != wfid
    forked_handle.get_result()

    assert trOneCount == 1
    assert stepTwoCount == 1
    assert trThreeCount == 2
    assert stepFourCount == 2
    assert trFiveCount == 2

    forked_handle = CRAWLOS.fork_workflow(wfid, 5)
    assert forked_handle.workflow_id != wfid
    forked_handle.get_result()

    assert trOneCount == 1
    assert stepTwoCount == 1
    assert trThreeCount == 2
    assert stepFourCount == 2
    assert trFiveCount == 3

    # invalid < 1 will default to 1
    forked_handle = CRAWLOS.fork_workflow(wfid, -1)
    assert forked_handle.workflow_id != wfid
    forked_handle.get_result()

    assert trOneCount == 2
    assert stepTwoCount == 2
    assert trThreeCount == 3
    assert stepFourCount == 3
    assert trFiveCount == 4


def test_restart_fromsteps_childwf(
    crawlos: CRAWLOS,
) -> None:

    stepOneCount = 0
    childwfCount = 0
    stepThreeCount = 0

    @CRAWLOS.workflow()
    def simple_workflow() -> None:
        stepOne()
        wfid = str(uuid.uuid4())
        with SetWorkflowID(wfid):
            handle = crawlos.start_workflow(
                child_workflow,
                wfid,
            )
        handle.get_result()
        stepThree()
        return

    @CRAWLOS.step()
    def stepOne() -> None:
        nonlocal stepOneCount
        stepOneCount += 1
        return

    @CRAWLOS.workflow()
    def child_workflow(id: str) -> str:
        nonlocal childwfCount
        childwfCount += 1
        return id

    @CRAWLOS.step()
    def stepThree() -> None:
        nonlocal stepThreeCount
        stepThreeCount += 1
        return

    @CRAWLOS.workflow()
    def fork(workflow_id: str, step: int) -> str:
        handle = CRAWLOS.fork_workflow(workflow_id, step)
        handle.get_result()
        return handle.get_workflow_id()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        h = CRAWLOS.start_workflow(simple_workflow)
    h.get_result()

    assert stepOneCount == 1
    assert childwfCount == 1
    assert stepThreeCount == 1

    forked_handle = CRAWLOS.fork_workflow(wfid, 2)
    forked_handle.get_result()
    assert forked_handle.workflow_id != wfid
    assert stepOneCount == 1
    assert childwfCount == 2
    assert stepThreeCount == 2

    forked_handle = CRAWLOS.fork_workflow(wfid, 3)
    forked_handle.get_result()
    assert forked_handle.workflow_id != wfid
    assert stepOneCount == 1
    assert childwfCount == 2
    assert stepThreeCount == 3

    # call fork from within a workflow
    forkwfid = str(uuid.uuid4())
    with SetWorkflowID(forkwfid):
        fh = CRAWLOS.start_workflow(fork, wfid, 1)
    firstforkedwfid = fh.get_result()
    assert firstforkedwfid != wfid
    assert stepOneCount == 2
    assert childwfCount == 3
    assert stepThreeCount == 4

    # call the workflow again with the same id
    # testing that fork is not called again
    with SetWorkflowID(forkwfid):
        fh2 = CRAWLOS.start_workflow(fork, wfid, 1)

    secondforkedwfid = fh2.get_result()
    assert secondforkedwfid == firstforkedwfid

    assert stepOneCount == 2
    assert childwfCount == 3
    assert stepThreeCount == 4


def test_fork_version(
    crawlos: CRAWLOS,
) -> None:

    stepOneCount = 0
    stepTwoCount = 0

    @CRAWLOS.workflow()
    def simple_workflow(x: int) -> int:
        return stepOne(x) + stepTwo(x)

    @CRAWLOS.step()
    def stepOne(x: int) -> int:
        nonlocal stepOneCount
        stepOneCount += 1
        return x + 1

    @CRAWLOS.step()
    def stepTwo(x: int) -> int:
        nonlocal stepTwoCount
        stepTwoCount += 1
        return x + 2

    input = 1
    output = 2 * input + 3

    workflow_id = str(uuid.uuid4())
    with SetWorkflowID(workflow_id):
        assert simple_workflow(input) == output

    # Fork the workflow with a different version. Verify it is set to that version.
    new_version = "my_new_version"
    handle = CRAWLOS.fork_workflow(workflow_id, 2, application_version=new_version)
    assert handle.get_status().app_version == new_version
    assert handle.get_status().queue_name == INTERNAL_QUEUE_NAME
    # Set the global version to this new version, verify the workflow completes
    GlobalParams.app_version = new_version
    assert handle.get_result() == output
    assert queue_entries_are_cleaned_up(crawlos)


def test_fork_timeout(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def blocking_workflow() -> None:
        while True:
            CRAWLOS.sleep(0.1)

    workflow_id = str(uuid.uuid4())
    with SetWorkflowID(workflow_id):
        handle = CRAWLOS.start_workflow(blocking_workflow)
    CRAWLOS.cancel_workflow(workflow_id)
    with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
        handle.get_result()

    # Forking with a short timeout should cancel the forked workflow too.
    forked_handle = CRAWLOS.fork_workflow(workflow_id, 1, timeout_seconds=0.1)
    assert forked_handle.get_status().workflow_timeout_ms == 100
    with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
        forked_handle.get_result()
    assert queue_entries_are_cleaned_up(crawlos)

    # Forking without a timeout should leave it unset.
    no_timeout_handle = CRAWLOS.fork_workflow(workflow_id, 1)
    assert no_timeout_handle.get_status().workflow_timeout_ms is None
    CRAWLOS.cancel_workflow(no_timeout_handle.workflow_id)
    with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
        no_timeout_handle.get_result()


def test_resume_and_fork_to_queue(crawlos: CRAWLOS) -> None:
    step_one_count = 0
    step_two_count = 0
    workflow_event = threading.Event()
    main_thread_event = threading.Event()

    @CRAWLOS.step()
    def step_one(x: int) -> int:
        nonlocal step_one_count
        step_one_count += 1
        return x + 1

    @CRAWLOS.step()
    def step_two(x: int) -> int:
        nonlocal step_two_count
        step_two_count += 1
        return x + 2

    @CRAWLOS.workflow()
    def simple_workflow(x: int) -> int:
        a = step_one(x)
        main_thread_event.set()
        workflow_event.wait()
        b = step_two(x)
        return a + b

    CRAWLOS.register_queue("test_resume_fork_queue")
    input = 5
    output = (input + 1) + (input + 2)

    # Enqueue workflow, let step_one run, then cancel before step_two
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = CRAWLOS.enqueue_workflow("test_resume_fork_queue", simple_workflow, input)
    main_thread_event.wait()
    CRAWLOS.cancel_workflow(wfid)
    workflow_event.set()
    with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
        handle.get_result()
    assert CRAWLOS.get_workflow_status(wfid).status == "CANCELLED"  # type: ignore[union-attr]
    assert step_one_count == 1
    assert step_two_count == 0

    # Resume the workflow onto the queue and verify queue_name
    resumed_handle = CRAWLOS.resume_workflow(wfid, queue_name="test_resume_fork_queue")
    assert resumed_handle.get_status().queue_name == "test_resume_fork_queue"
    assert resumed_handle.get_result() == output
    assert step_one_count == 1  # Step 1 replayed from checkpoint
    assert step_two_count == 1

    # Fork the workflow onto the queue from step 2 and verify queue_name
    forked_handle = CRAWLOS.fork_workflow(
        wfid, 2, queue_name="test_resume_fork_queue", queue_partition_key="my_partition"
    )
    assert forked_handle.get_status().queue_name == "test_resume_fork_queue"
    assert forked_handle.get_status().forked_from == wfid
    assert forked_handle.get_result() == output
    assert step_one_count == 1  # Step 1 replayed from checkpoint
    assert step_two_count == 2  # Step 2 was re-executed

    assert queue_entries_are_cleaned_up(crawlos)


def _cutoff_past_all_completions() -> int:
    """A cutoff every completion so far falls strictly before. completed_at is stamped
    by the database and rounded to the millisecond, while a wall-clock cutoff taken
    right after a workflow finishes truncates, so the two can land on the same value
    and spare the row. Only rows with no completed_at need to survive these cutoffs."""
    return int(time.time() * 1000) + 1000


def _status_timestamp(crawlos: CRAWLOS, workflow_id: str, column: str) -> Optional[int]:
    """Read a DB-stamped timestamp, so a test can derive its cutoff from the same
    clock the rows were written with instead of racing the Python clock against it."""
    with crawlos._sys_db.engine.begin() as c:
        value = c.execute(
            sa.select(SystemSchema.workflow_status.c[column]).where(
                SystemSchema.workflow_status.c.workflow_uuid == workflow_id
            )
        ).scalar()
    return None if value is None else int(value)


def test_garbage_collection(crawlos: CRAWLOS, skip_with_sqlite_imprecise_time: None) -> None:
    event = threading.Event()
    started = threading.Event()

    @CRAWLOS.step()
    def step(x: int) -> int:
        return x

    @CRAWLOS.transaction()
    def txn(x: int) -> int:
        CRAWLOS.sql_session.execute(sa.text("SELECT 1")).fetchall()
        return x

    @CRAWLOS.workflow()
    def workflow(x: int) -> int:
        step(x)
        txn(x)
        return x

    @CRAWLOS.workflow()
    def blocked_workflow() -> str:
        txn(0)
        started.set()
        event.wait()
        workflow_id = CRAWLOS.workflow_id
        assert workflow_id is not None
        return workflow_id

    num_workflows = 10

    handle = CRAWLOS.start_workflow(blocked_workflow)
    # Wait for its txn output to commit so GC assertions can count on it
    assert started.wait(timeout=30)
    # A cutoff taken from this row's own created_at while it is provably still
    # running. +1 is the smallest value that puts its creation behind the cutoff.
    blocked_created_at = _status_timestamp(crawlos, handle.workflow_id, "created_at")
    assert blocked_created_at is not None
    blocked_cutoff = blocked_created_at + 1
    for i in range(num_workflows):
        assert workflow(i) == i

    # Garbage collect all but one workflow
    garbage_collect(crawlos, cutoff_epoch_timestamp_ms=None, rows_threshold=1)
    # Verify two workflows remain: the newest and the blocked workflow
    workflows = CRAWLOS.list_workflows()
    assert len(workflows) == 2
    assert workflows[0].workflow_id == handle.workflow_id
    # Verify txn outputs are preserved only for the remaining workflows
    assert crawlos._app_db
    with crawlos._app_db.engine.begin() as c:
        rows = c.execute(
            sa.select(
                ApplicationSchema.transaction_outputs.c.workflow_uuid,
            )
        ).all()
        assert len(rows) == 2

    # Garbage collect all previous workflows
    garbage_collect(
        crawlos,
        cutoff_epoch_timestamp_ms=_cutoff_past_all_completions(),
        rows_threshold=None,
    )
    # Verify only the blocked workflow remains
    workflows = CRAWLOS.list_workflows()
    assert len(workflows) == 1
    assert workflows[0].workflow_id == handle.workflow_id
    # Verify txn outputs are preserved only for the remaining workflow
    with crawlos._app_db.engine.begin() as c:
        rows = c.execute(
            sa.select(
                ApplicationSchema.transaction_outputs.c.workflow_uuid,
            )
        ).all()
        assert len(rows) == 1

    # Finish the blocked workflow
    event.set()
    assert handle.get_result() is not None
    blocked_completed_at = _status_timestamp(crawlos, handle.workflow_id, "completed_at")
    assert blocked_completed_at is not None
    # Retention keys on completion, not creation. Asserted rather than assumed: if
    # these collapsed to one instant the survival check below would be vacuous.
    assert blocked_created_at < blocked_cutoff <= blocked_completed_at
    # So the cutoff from while it was running spares it, though it was created first
    garbage_collect(crawlos, cutoff_epoch_timestamp_ms=blocked_cutoff, rows_threshold=None)
    assert [w.workflow_id for w in CRAWLOS.list_workflows()] == [handle.workflow_id]

    # Once the cutoff passes its completion, it is collected
    garbage_collect(
        crawlos, cutoff_epoch_timestamp_ms=blocked_completed_at + 1, rows_threshold=None
    )
    assert len(CRAWLOS.list_workflows()) == 0

    # ENQUEUED and DELAYED workflows must not be garbage collected
    # worker_concurrency=0 blocks dequeue so the workflow deterministically stays ENQUEUED
    CRAWLOS.register_queue("gc_test_queue", worker_concurrency=0)

    @CRAWLOS.workflow()
    def gc_test_workflow() -> None:
        pass

    enqueued_handle = CRAWLOS.enqueue_workflow("gc_test_queue", gc_test_workflow)
    with SetEnqueueOptions(delay_seconds=60.0):
        delayed_handle = CRAWLOS.enqueue_workflow("gc_test_queue", gc_test_workflow)

    garbage_collect(
        crawlos, cutoff_epoch_timestamp_ms=int(time.time() * 1000), rows_threshold=None
    )
    workflows = CRAWLOS.list_workflows()
    wf_ids = {w.workflow_id for w in workflows}
    assert enqueued_handle.workflow_id in wf_ids
    assert delayed_handle.workflow_id in wf_ids

    # Cancelling makes the row eligible: CANCELLED is not one of the in-flight
    # statuses the sweep excludes.
    CRAWLOS.cancel_workflow(enqueued_handle.workflow_id)
    CRAWLOS.cancel_workflow(delayed_handle.workflow_id)

    # Resuming must put it back into an excluded status: that is the only thing
    # stopping GC from deleting a workflow that can run again.
    CRAWLOS.resume_workflow(enqueued_handle.workflow_id, queue_name="gc_test_queue")
    garbage_collect(
        crawlos,
        cutoff_epoch_timestamp_ms=_cutoff_past_all_completions(),
        rows_threshold=None,
    )
    assert enqueued_handle.workflow_id in {w.workflow_id for w in CRAWLOS.list_workflows()}

    # Clean up so it doesn't interfere with the rest of the test
    CRAWLOS.cancel_workflow(enqueued_handle.workflow_id)

    # Verify GC runs without error on a blank table
    garbage_collect(crawlos, cutoff_epoch_timestamp_ms=None, rows_threshold=1)

    # Run workflows, wait, run them again
    for i in range(num_workflows):
        assert workflow(i) == i
    time.sleep(1)
    # Capture the cutoff between the two batches. Doing it here (rather than after
    # the second batch with a -1s offset) makes the test independent of how long
    # the second batch takes to run, which can exceed 1s under load and otherwise
    # cause some second-batch workflows to be GC'ed.
    gc_cutoff_ms = int(time.time() * 1000)
    for i in range(num_workflows):
        assert workflow(i) == i

    # GC the first half, verify only half were GC'ed
    garbage_collect(
        crawlos,
        cutoff_epoch_timestamp_ms=gc_cutoff_ms,
        rows_threshold=None,
    )
    workflows = CRAWLOS.list_workflows()
    assert len(workflows) == num_workflows


# batch_size: 3 = short final batch, 5 = exact multiple, 20 = larger than all eligible rows
def _delete_target(statement: str) -> str:
    """The table a DELETE targets, ignoring any table named in a subquery. The
    payload sweep's deletes carry `NOT EXISTS (... FROM workflow_status ...)`, so
    a substring test counts them as status deletes."""
    head = statement.lstrip()
    if not head.upper().startswith("DELETE FROM"):
        return ""
    return head[len("DELETE FROM") :].strip().split()[0].rsplit(".", 1)[-1].strip('"')


@pytest.mark.parametrize("batch_size", [3, 5, 20])
def test_garbage_collection_batched(
    crawlos: CRAWLOS, skip_with_sqlite_imprecise_time: None, batch_size: int
) -> None:
    event = threading.Event()
    started = threading.Event()

    @CRAWLOS.transaction()
    def txn(x: int) -> int:
        CRAWLOS.sql_session.execute(sa.text("SELECT 1")).fetchall()
        return x

    @CRAWLOS.workflow()
    def workflow(x: int) -> int:
        txn(x)
        return x

    @CRAWLOS.workflow()
    def blocked_workflow() -> str:
        txn(0)
        started.set()
        event.wait()
        workflow_id = CRAWLOS.workflow_id
        assert workflow_id is not None
        return workflow_id

    num_workflows = 10

    handle = CRAWLOS.start_workflow(blocked_workflow)
    # Wait for its txn output to commit so GC assertions can count on it
    assert started.wait(timeout=30)
    for i in range(num_workflows):
        assert workflow(i) == i
        # Space out created_at so watermark batches split deterministically
        time.sleep(0.005)

    assert crawlos._app_db

    # Count DELETE statements per table to verify del are batched
    sys_delete_counts: list[int] = []
    app_delete_counts: list[int] = []

    def count_sys_deletes(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        if _delete_target(statement) == "workflow_status":
            sys_delete_counts.append(1)

    def count_app_deletes(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        if _delete_target(statement) == "transaction_outputs":
            app_delete_counts.append(1)

    sa_event.listen(crawlos._sys_db.engine, "before_cursor_execute", count_sys_deletes)
    sa_event.listen(crawlos._app_db.engine, "before_cursor_execute", count_app_deletes)
    try:
        garbage_collect(
            crawlos,
            cutoff_epoch_timestamp_ms=_cutoff_past_all_completions(),
            rows_threshold=None,
            batch_size=batch_size,
        )
    finally:
        sa_event.remove(crawlos._sys_db.engine, "before_cursor_execute", count_sys_deletes)
        sa_event.remove(crawlos._app_db.engine, "before_cursor_execute", count_app_deletes)

    # Each loop runs num_workflows // batch_size full batches plus a final remainder delete
    assert len(sys_delete_counts) == num_workflows // batch_size + 1
    assert len(app_delete_counts) == num_workflows // batch_size + 1

    workflows = CRAWLOS.list_workflows()
    assert len(workflows) == 1
    assert workflows[0].workflow_id == handle.workflow_id
    with crawlos._app_db.engine.begin() as c:
        rows = c.execute(
            sa.select(ApplicationSchema.transaction_outputs.c.workflow_uuid)
        ).all()
        assert len(rows) == 1
        assert rows[0][0] == handle.workflow_id

    # worker_concurrency=0 blocks dequeue so the workflow deterministically stays ENQUEUED
    CRAWLOS.register_queue("gc_batched_test_queue", worker_concurrency=0)

    @CRAWLOS.workflow()
    def gc_test_workflow() -> None:
        pass

    enqueued_handle = CRAWLOS.enqueue_workflow("gc_batched_test_queue", gc_test_workflow)
    with SetEnqueueOptions(delay_seconds=60.0):
        delayed_handle = CRAWLOS.enqueue_workflow(
            "gc_batched_test_queue", gc_test_workflow
        )

    event.set()
    assert handle.get_result() is not None
    garbage_collect(
        crawlos,
        cutoff_epoch_timestamp_ms=_cutoff_past_all_completions(),
        rows_threshold=None,
        batch_size=1,
    )
    wf_ids = {w.workflow_id for w in CRAWLOS.list_workflows()}
    assert wf_ids == {enqueued_handle.workflow_id, delayed_handle.workflow_id}
    with crawlos._app_db.engine.begin() as c:
        rows = c.execute(
            sa.select(ApplicationSchema.transaction_outputs.c.workflow_uuid)
        ).all()
        assert len(rows) == 0

    CRAWLOS.cancel_workflow(enqueued_handle.workflow_id)
    CRAWLOS.cancel_workflow(delayed_handle.workflow_id)

    garbage_collect(
        crawlos, cutoff_epoch_timestamp_ms=None, rows_threshold=1, batch_size=batch_size
    )
    garbage_collect(
        crawlos, cutoff_epoch_timestamp_ms=None, rows_threshold=1, batch_size=batch_size
    )


def test_garbage_collection_batched_rows_threshold(
    crawlos: CRAWLOS, skip_with_sqlite_imprecise_time: None
) -> None:
    @CRAWLOS.workflow()
    def workflow(x: int) -> int:
        return x

    num_workflows = 10
    rows_threshold = 4

    workflow_ids: list[str] = []
    for i in range(num_workflows):
        handle = CRAWLOS.start_workflow(workflow, i)
        assert handle.get_result() == i
        workflow_ids.append(handle.workflow_id)
        time.sleep(0.005)

    # worker_concurrency=0 blocks dequeue, so these stay ENQUEUED. They are the
    # newest rows by created_at and the sweep cannot delete them, so they must not
    # count toward the threshold -- otherwise a backlog consumes the whole quota
    # and every completed workflow is collected.
    CRAWLOS.register_queue("gc_threshold_queue", worker_concurrency=0)
    enqueued_ids = [
        CRAWLOS.enqueue_workflow("gc_threshold_queue", workflow, i).workflow_id
        for i in range(num_workflows)
    ]

    garbage_collect(
        crawlos,
        cutoff_epoch_timestamp_ms=None,
        rows_threshold=rows_threshold,
        batch_size=3,
    )

    # The threshold counts completions, not rows: exactly the newest rows_threshold
    # completed workflows survive, and the in-flight rows all survive besides.
    surviving_ids = {w.workflow_id for w in CRAWLOS.list_workflows()}
    assert surviving_ids == set(workflow_ids[-rows_threshold:]) | set(enqueued_ids)

    for workflow_id in enqueued_ids:
        CRAWLOS.cancel_workflow(workflow_id)


def test_garbage_collection_collects_rows_that_terminalize_mid_sweep(
    crawlos: CRAWLOS, skip_with_sqlite_imprecise_time: None
) -> None:
    """A row that terminalizes mid-pass takes completed_at > cutoff and cannot fall
    below the watermark, but an imported row lands with whatever completed_at it
    carries. The final batch has to take every remaining eligible row, wherever it
    falls."""

    @CRAWLOS.workflow()
    def workflow(x: int) -> int:
        return x

    for i in range(10):
        assert workflow(i) == i
        time.sleep(0.005)

    stowaway = f"stowaway-{uuid.uuid4()}"
    deletes = 0
    injected = False

    def inject_below_the_watermark(
        conn: Any, cursor: Any, statement: str, *args: Any, **kwargs: Any
    ) -> None:
        # Inject before the second batch, once the watermark has advanced past
        # completed_at=1: from here no bounded batch can reach the row, so only the
        # final unbounded delete can. Its own connection, so it commits at once.
        nonlocal deletes, injected
        if injected or _delete_target(statement) != "workflow_status":
            return
        deletes += 1
        if deletes < 2:
            return
        injected = True
        with crawlos._sys_db.engine.begin() as c:
            c.execute(
                sa.insert(SystemSchema.workflow_status).values(
                    workflow_uuid=stowaway,
                    status="SUCCESS",
                    name="stowaway",
                    created_at=1,
                    updated_at=1,
                    completed_at=1,
                )
            )

    sa_event.listen(
        crawlos._sys_db.engine, "before_cursor_execute", inject_below_the_watermark
    )
    try:
        garbage_collect(
            crawlos,
            cutoff_epoch_timestamp_ms=_cutoff_past_all_completions(),
            rows_threshold=None,
            batch_size=3,
        )
    finally:
        sa_event.remove(
            crawlos._sys_db.engine, "before_cursor_execute", inject_below_the_watermark
        )

    assert injected, "the sweep never issued a batched delete"
    assert stowaway not in {w.workflow_id for w in CRAWLOS.list_workflows()}


def test_garbage_collection_batched_resumable(
    crawlos: CRAWLOS, skip_with_sqlite_imprecise_time: None
) -> None:
    @CRAWLOS.workflow()
    def workflow(x: int) -> int:
        return x

    num_workflows = 10
    batch_size = 3

    for i in range(num_workflows):
        assert workflow(i) == i
        # Space out created_at so the first batch deletes exactly batch_size rows
        time.sleep(0.005)

    # let 1st DELETE batch through, then fail the second
    delete_count = 0

    def fail_second_delete(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        nonlocal delete_count
        if _delete_target(statement) == "workflow_status":
            delete_count += 1
            if delete_count > 1:
                raise RuntimeError("injected garbage collection failure")

    sa_event.listen(crawlos._sys_db.engine, "before_cursor_execute", fail_second_delete)
    try:
        with pytest.raises(Exception, match="injected garbage collection failure"):
            crawlos._sys_db.garbage_collect(
                cutoff_epoch_timestamp_ms=_cutoff_past_all_completions(),
                rows_threshold=None,
                batch_size=batch_size,
            )
    finally:
        sa_event.remove(
            crawlos._sys_db.engine, "before_cursor_execute", fail_second_delete
        )

    # first batch committed before failure & wasn't rolled back
    assert len(CRAWLOS.list_workflows()) == num_workflows - batch_size

    # rerunning GC completes deletion
    crawlos._sys_db.garbage_collect(
        cutoff_epoch_timestamp_ms=_cutoff_past_all_completions(),
        rows_threshold=None,
        batch_size=batch_size,
    )
    assert len(CRAWLOS.list_workflows()) == 0


def test_garbage_collection_batch_size_validation(crawlos: CRAWLOS) -> None:
    assert crawlos._app_db
    for invalid_batch_size in (0, -1):
        with pytest.raises(ValueError):
            garbage_collect(
                crawlos,
                cutoff_epoch_timestamp_ms=1,
                rows_threshold=None,
                batch_size=invalid_batch_size,
            )
        with pytest.raises(ValueError):
            crawlos._sys_db.garbage_collect(
                cutoff_epoch_timestamp_ms=1,
                rows_threshold=None,
                batch_size=invalid_batch_size,
            )
        with pytest.raises(ValueError):
            crawlos._app_db.garbage_collect(1, [], batch_size=invalid_batch_size)


def test_global_timeout(crawlos: CRAWLOS, skip_with_sqlite_imprecise_time: None) -> None:
    # Skipped on imprecise-time SQLite: second-granularity created_at can eat
    # the 1s margin between the cutoff and the final workflow's start time.
    event = threading.Event()

    @CRAWLOS.workflow()
    def blocked_workflow() -> str:
        while not event.wait(0):
            CRAWLOS.sleep(0.1)
        workflow_id = CRAWLOS.workflow_id
        assert workflow_id is not None
        return workflow_id

    num_workflows = 10
    handles = [CRAWLOS.start_workflow(blocked_workflow) for _ in range(num_workflows)]

    # Wait two seconds, start one final workflow, then timeout all workflows started more than one second ago
    time.sleep(2)
    final_handle = CRAWLOS.start_workflow(blocked_workflow)
    cutoff_epoch_timestamp_ms = int(time.time() * 1000) - 1000
    global_timeout(crawlos, cutoff_epoch_timestamp_ms)

    # Verify all workflows started before the global timeout are cancelled
    for handle in handles:
        with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
            handle.get_result()
    event.set()
    assert final_handle.get_result() is not None


def test_fork_events(crawlos: CRAWLOS) -> None:
    key = "key"
    event = threading.Event()

    @CRAWLOS.step()
    def step(val: int) -> None:
        CRAWLOS.set_event(key, val)

    @CRAWLOS.workflow()
    def workflow() -> str:
        event.wait()
        CRAWLOS.set_event(key, 0)
        CRAWLOS.set_event(key, 1)
        step(2)
        assert CRAWLOS.workflow_id
        return CRAWLOS.workflow_id

    # Verify the workflow runs and the event's final value is correct
    event.set()
    handle = CRAWLOS.start_workflow(workflow)
    assert handle.get_result() == handle.workflow_id
    assert CRAWLOS.get_event(handle.workflow_id, key) == 2

    # Block the workflow so forked workflows cannot advance
    event.clear()

    # Fork the workflow from each step, verify the event is set to the appropriate value
    fork_one = CRAWLOS.fork_workflow(handle.workflow_id, 1)
    assert CRAWLOS.get_event(fork_one.workflow_id, key, timeout_seconds=0.0) is None
    fork_two = CRAWLOS.fork_workflow(handle.workflow_id, 2)
    assert CRAWLOS.get_event(fork_two.workflow_id, key) == 0
    fork_three = CRAWLOS.fork_workflow(handle.workflow_id, 3)
    assert CRAWLOS.get_event(fork_three.workflow_id, key) == 1
    fork_four = CRAWLOS.fork_workflow(handle.workflow_id, 4)
    assert CRAWLOS.get_event(fork_four.workflow_id, key) == 2
    # Fork from a fork
    fork_five = CRAWLOS.fork_workflow(fork_four.workflow_id, 4)
    assert CRAWLOS.get_event(fork_four.workflow_id, key) == 2

    # Unblock the forked workflows, verify they successfully complete
    event.set()
    for handle in [fork_one, fork_two, fork_three, fork_four, fork_five]:
        assert handle.get_result()
        assert CRAWLOS.get_event(handle.workflow_id, key) == 2


def test_fork_streams(crawlos: CRAWLOS) -> None:
    key = "key"
    event = threading.Event()

    def read_stream(id: str, x: int) -> list[int]:
        gen = CRAWLOS.read_stream(id, key)
        return [next(gen) for _ in range(x)]

    @CRAWLOS.step()
    def step(val: int) -> None:
        CRAWLOS.write_stream(key, val)

    @CRAWLOS.workflow()
    def workflow() -> str:
        event.wait()
        CRAWLOS.write_stream(key, 0)
        CRAWLOS.write_stream(key, 1)
        step(2)
        CRAWLOS.close_stream(key)
        assert CRAWLOS.workflow_id
        return CRAWLOS.workflow_id

    # Verify the workflow runs and streams the appropriate values
    event.set()
    handle = CRAWLOS.start_workflow(workflow)
    assert handle.get_result() == handle.workflow_id
    assert list(CRAWLOS.read_stream(handle.workflow_id, key)) == [0, 1, 2]

    # Block the workflow so forked workflows cannot advance
    event.clear()

    # Fork the workflow from each step, verify the stream contains the appropriate values
    fork_one = CRAWLOS.fork_workflow(handle.workflow_id, 1)
    assert read_stream(fork_one.workflow_id, 0) == []
    fork_two = CRAWLOS.fork_workflow(handle.workflow_id, 2)
    assert read_stream(fork_two.workflow_id, 1) == [0]
    fork_three = CRAWLOS.fork_workflow(handle.workflow_id, 3)
    assert read_stream(fork_three.workflow_id, 2) == [0, 1]
    fork_four = CRAWLOS.fork_workflow(handle.workflow_id, 4)
    assert read_stream(fork_four.workflow_id, 3) == [0, 1, 2]
    fork_five = CRAWLOS.fork_workflow(handle.workflow_id, 5)
    assert list(CRAWLOS.read_stream(fork_five.workflow_id, key)) == [0, 1, 2]

    # Unblock the forked workflows, verify they successfully complete
    event.set()
    for handle in [fork_one, fork_two, fork_three, fork_four, fork_five]:
        assert handle.get_result()
        assert list(CRAWLOS.read_stream(handle.workflow_id, key)) == [0, 1, 2]


def test_fork_from_failure(crawlos: CRAWLOS) -> None:
    step_one_count = 0
    step_two_count = 0
    step_three_count = 0

    @CRAWLOS.step()
    def step_one() -> int:
        nonlocal step_one_count
        step_one_count += 1
        return 1

    @CRAWLOS.step()
    def step_two() -> int:
        nonlocal step_two_count
        step_two_count += 1
        if step_two_count == 1:  # fail on first call only (wf1)
            raise Exception("step two failed")
        return 2

    @CRAWLOS.step()
    def step_three() -> int:
        nonlocal step_three_count
        step_three_count += 1
        if step_three_count == 1:  # fail on first call only (wf2)
            raise Exception("step three failed")
        return 3

    @CRAWLOS.workflow()
    def three_step_workflow() -> int:
        return step_one() + step_two() + step_three()

    # wf1: step 2 fails → last failed step is 2
    wf1_id = str(uuid.uuid4())
    with SetWorkflowID(wf1_id):
        with pytest.raises(Exception, match="step two failed"):
            three_step_workflow()
    assert step_one_count == 1
    assert step_two_count == 1
    assert step_three_count == 0

    # wf2: step 2 succeeds, step 3 fails → last failed step is 3
    wf2_id = str(uuid.uuid4())
    with SetWorkflowID(wf2_id):
        with pytest.raises(Exception, match="step three failed"):
            three_step_workflow()
    assert step_one_count == 2
    assert step_two_count == 2
    assert step_three_count == 1

    # wf3: all steps succeed → no failed step, fall back to last step (3)
    wf3_id = str(uuid.uuid4())
    with SetWorkflowID(wf3_id):
        assert three_step_workflow() == 6
    assert step_one_count == 3
    assert step_two_count == 3
    assert step_three_count == 2

    # --- from_last_failure mode ---
    # wf1 forks from step 2 (failed), wf2 from step 3 (failed), wf3 from step 3 (fallback)
    forked_ids = crawlos._sys_db.fork_from_failure(
        [wf1_id, wf2_id, wf3_id],
        application_version=None,
        from_last_failure=True,
    )
    assert len(forked_ids) == 3

    fork1: WorkflowHandle[int] = CRAWLOS.retrieve_workflow(forked_ids[0])
    fork2: WorkflowHandle[int] = CRAWLOS.retrieve_workflow(forked_ids[1])
    fork3: WorkflowHandle[int] = CRAWLOS.retrieve_workflow(forked_ids[2])
    assert fork1.get_result() == 6
    assert fork2.get_result() == 6
    assert fork3.get_result() == 6

    assert step_one_count == 3  # replayed for all three forks
    assert step_two_count == 4  # re-run for fork1 only
    assert step_three_count == 5  # re-run for all three forks

    # --- from_last_step mode ---
    # All three fork from their last step (step 2 for wf1, step 3 for wf2 and wf3)
    forked_ids_last = crawlos._sys_db.fork_from_failure(
        [wf1_id, wf2_id, wf3_id],
        application_version=None,
        from_last_step=True,
    )
    f1: WorkflowHandle[int] = CRAWLOS.retrieve_workflow(forked_ids_last[0])
    f2: WorkflowHandle[int] = CRAWLOS.retrieve_workflow(forked_ids_last[1])
    f3: WorkflowHandle[int] = CRAWLOS.retrieve_workflow(forked_ids_last[2])
    assert f1.get_result() == 6
    assert f2.get_result() == 6
    assert f3.get_result() == 6

    # wf1's last step is 2 (step_three never ran), so step_two re-runs
    assert step_two_count == 5
    # wf2 and wf3 last step is 3, so step_three re-runs for both plus wf1's fork
    assert step_three_count == 8  # +3 (all three forks re-run step_three)

    # --- from_step mode ---
    # Fork all from step 1: all steps re-executed
    forked_ids_step = crawlos._sys_db.fork_from_failure(
        [wf3_id],
        application_version=None,
        from_step=1,
    )
    fs: WorkflowHandle[int] = CRAWLOS.retrieve_workflow(forked_ids_step[0])
    assert fs.get_result() == 6
    assert step_one_count == 4  # re-run
    assert step_two_count == 6  # re-run
    assert step_three_count == 9  # re-run

    # --- from_step_name mode ---
    # Fork wf3 from the last occurrence of "step_two"
    forked_ids_name = crawlos._sys_db.fork_from_failure(
        [wf3_id],
        application_version=None,
        from_step_name=step_two.__qualname__,
    )
    fn: WorkflowHandle[int] = CRAWLOS.retrieve_workflow(forked_ids_name[0])
    assert fn.get_result() == 6
    assert step_one_count == 4  # replayed
    assert step_two_count == 7  # re-run
    assert step_three_count == 10  # re-run

    # --- stepless workflows restart from the beginning ---
    # A workflow with no recorded steps has nothing to resume from, so both
    # step-deriving modes fork it from step 1 rather than failing.
    stepless_count = 0

    @CRAWLOS.workflow()
    def stepless_workflow() -> int:
        nonlocal stepless_count
        stepless_count += 1
        return 42

    wf4_id = str(uuid.uuid4())
    with SetWorkflowID(wf4_id):
        assert stepless_workflow() == 42
    assert stepless_count == 1
    assert CRAWLOS.list_workflow_steps(wf4_id) == []

    for mode in ({"from_last_failure": True}, {"from_last_step": True}):
        forked_stepless = crawlos._sys_db.fork_from_failure(
            [wf4_id], application_version=None, **mode  # type: ignore[arg-type]
        )
        fk: WorkflowHandle[int] = CRAWLOS.retrieve_workflow(forked_stepless[0])
        assert fk.get_result() == 42
    assert stepless_count == 3  # the body re-ran from the top for both forks

    # A stepless workflow mixed into a batch does not break its peers.
    forked_mixed = crawlos._sys_db.fork_from_failure(
        [wf4_id, wf3_id],
        application_version=None,
        from_last_step=True,
    )
    mixed_stepless: WorkflowHandle[int] = CRAWLOS.retrieve_workflow(forked_mixed[0])
    mixed_stepped: WorkflowHandle[int] = CRAWLOS.retrieve_workflow(forked_mixed[1])
    assert mixed_stepless.get_result() == 42
    assert mixed_stepped.get_result() == 6
    assert stepless_count == 4

    # --- validation: from_step_name errors when step not found ---
    # wf1 never ran step_three, so this should raise
    with pytest.raises(Exception, match="has no step named"):
        crawlos._sys_db.fork_from_failure(
            [wf1_id],
            application_version=None,
            from_step_name=step_three.__qualname__,
        )
    # A stepless workflow has no named step either, so this still raises.
    with pytest.raises(Exception, match="has no step named"):
        crawlos._sys_db.fork_from_failure(
            [wf4_id],
            application_version=None,
            from_step_name=step_one.__qualname__,
        )
    # Nonexistent step name should also raise
    with pytest.raises(Exception, match="has no step named"):
        crawlos._sys_db.fork_from_failure(
            [wf3_id],
            application_version=None,
            from_step_name="nonexistent_step",
        )

    # --- validation: specifying no mode raises ---
    with pytest.raises(ValueError, match="Exactly one"):
        crawlos._sys_db.fork_from_failure([wf3_id], application_version=None)

    # --- validation: specifying multiple modes raises ---
    with pytest.raises(ValueError, match="Exactly one"):
        crawlos._sys_db.fork_from_failure(
            [wf3_id],
            application_version=None,
            from_last_failure=True,
            from_last_step=True,
        )

    # All originals should be marked as having been forked from.
    for wid in [wf1_id, wf2_id, wf3_id, wf4_id]:
        wid_status = CRAWLOS.get_workflow_status(wid)
        assert wid_status is not None
        assert wid_status.was_forked_from is True

    # Verify list_workflows filter still works.
    forked_from_workflows = CRAWLOS.list_workflows(was_forked_from=True)
    assert {w.workflow_id for w in forked_from_workflows} == {
        wf1_id,
        wf2_id,
        wf3_id,
        wf4_id,
    }


def test_fork_replacement_children(crawlos: CRAWLOS) -> None:
    multiplier = 2

    @CRAWLOS.step()
    def child_step(x: int) -> int:
        return x * multiplier

    @CRAWLOS.workflow()
    def child_wf(x: int) -> int:
        return child_step(x)

    @CRAWLOS.step()
    def combine(results: list[int]) -> int:
        return sum(results)

    child_ids: list[str] = []

    @CRAWLOS.workflow()
    def parent_wf() -> int:
        h1 = CRAWLOS.start_workflow(child_wf, 10)
        h2 = CRAWLOS.start_workflow(child_wf, 20)
        h3 = CRAWLOS.start_workflow(child_wf, 30)
        h4 = CRAWLOS.start_workflow(child_wf, 40)
        h5 = CRAWLOS.start_workflow(child_wf, 50)
        child_ids.clear()
        child_ids.extend([h.workflow_id for h in [h1, h2, h3, h4, h5]])
        results = [h.get_result() for h in [h1, h2, h3, h4, h5]]
        return combine(results)

    # Run the parent. Children return x*2.
    parent_handle = CRAWLOS.start_workflow(parent_wf)
    original_result = parent_handle.get_result()
    # [10*2, 20*2, 30*2, 40*2, 50*2] = [20, 40, 60, 80, 100] → sum = 300
    assert original_result == 300
    assert len(child_ids) == 5
    orig_ids = list(child_ids)

    # Change the multiplier so forked children produce different results.
    multiplier = 10

    # Fork children 0, 2, and 4 from step 1 (re-run child_step with new multiplier).
    forked_child_0 = CRAWLOS.fork_workflow(orig_ids[0], 1)
    forked_child_2 = CRAWLOS.fork_workflow(orig_ids[2], 1)
    forked_child_4 = CRAWLOS.fork_workflow(orig_ids[4], 1)
    assert forked_child_0.get_result() == 100  # 10 * 10
    assert forked_child_2.get_result() == 300  # 30 * 10
    assert forked_child_4.get_result() == 500  # 50 * 10

    # Fork the parent from step 6 (combine step, after the 5 start_workflow steps).
    # Steps 1-5 are replayed with replaced child_workflow_ids.
    # The workflow then re-reads results from the new children before re-executing combine.
    forked_parent = CRAWLOS.fork_workflow(
        parent_handle.workflow_id,
        6,
        replacement_children={
            orig_ids[0]: forked_child_0.workflow_id,
            orig_ids[2]: forked_child_2.workflow_id,
            orig_ids[4]: forked_child_4.workflow_id,
        },
    )
    forked_result = forked_parent.get_result()
    # [10*10, 20*2, 30*10, 40*2, 50*10] = [100, 40, 300, 80, 500] → sum = 1020
    assert forked_result == 1020


def test_get_all_events(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def event_workflow() -> str:
        CRAWLOS.set_event("key1", "value1")
        CRAWLOS.set_event("key2", 42)
        CRAWLOS.set_event("key1", "updated")
        return CRAWLOS.workflow_id  # type: ignore

    handle = CRAWLOS.start_workflow(event_workflow)
    wfid = handle.get_result()

    events = crawlos._sys_db.get_all_events(wfid)
    assert events == {"key1": "updated", "key2": 42}

    # Empty workflow has no events
    empty_events = crawlos._sys_db.get_all_events("nonexistent")
    assert empty_events == {}


def test_get_all_notifications(crawlos: CRAWLOS) -> None:
    recv_event = threading.Event()

    @CRAWLOS.workflow()
    def receiver_workflow() -> str:
        CRAWLOS.recv(topic="topic_a")
        CRAWLOS.recv(topic="topic_b")
        recv_event.set()
        return CRAWLOS.workflow_id  # type: ignore

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = CRAWLOS.start_workflow(receiver_workflow)

    # Send messages to the receiver workflow (two consumed, one unconsumed)
    CRAWLOS.send(wfid, "hello", topic="topic_a")
    CRAWLOS.send(wfid, {"data": 123}, topic="topic_b")
    recv_event.wait()
    handle.get_result()

    # Send an extra message that the workflow never consumes
    CRAWLOS.send(wfid, "unconsumed", topic="topic_c")

    notifications = crawlos._sys_db.get_all_notifications(wfid)
    assert len(notifications) == 3
    assert notifications[0]["topic"] == "topic_a"
    assert notifications[0]["message"] == "hello"
    assert notifications[0]["consumed"] is True
    assert notifications[1]["topic"] == "topic_b"
    assert notifications[1]["message"] == {"data": 123}
    assert notifications[1]["consumed"] is True
    assert notifications[2]["topic"] == "topic_c"
    assert notifications[2]["message"] == "unconsumed"
    assert notifications[2]["consumed"] is False

    # Nonexistent workflow has no notifications
    assert crawlos._sys_db.get_all_notifications("nonexistent") == []


def test_get_all_notifications_null_topic(crawlos: CRAWLOS) -> None:
    recv_event = threading.Event()

    @CRAWLOS.workflow()
    def receiver_workflow() -> str:
        CRAWLOS.recv()
        recv_event.set()
        return CRAWLOS.workflow_id  # type: ignore

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = CRAWLOS.start_workflow(receiver_workflow)

    CRAWLOS.send(wfid, "no_topic_msg")
    recv_event.wait()
    handle.get_result()

    notifications = crawlos._sys_db.get_all_notifications(wfid)
    assert len(notifications) == 1
    assert notifications[0]["topic"] is None
    assert notifications[0]["message"] == "no_topic_msg"


def test_get_all_stream_entries(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def stream_workflow() -> str:
        CRAWLOS.write_stream("stream_a", 10)
        CRAWLOS.write_stream("stream_a", 20)
        CRAWLOS.write_stream("stream_b", "hello")
        CRAWLOS.close_stream("stream_a")
        CRAWLOS.close_stream("stream_b")
        return CRAWLOS.workflow_id  # type: ignore

    handle = CRAWLOS.start_workflow(stream_workflow)
    wfid = handle.get_result()

    streams = crawlos._sys_db.get_all_stream_entries(wfid)
    assert streams == {"stream_a": [10, 20], "stream_b": ["hello"]}

    # Nonexistent workflow has no streams
    assert crawlos._sys_db.get_all_stream_entries("nonexistent") == {}


def test_client_delete_workflow(client: CRAWLOSClient, crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def simple_workflow(x: int) -> int:
        return x

    # Test single delete
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert simple_workflow(1) == 1
    assert len(client.list_workflows(workflow_ids=[wfid])) == 1
    client.delete_workflow(wfid)
    assert len(client.list_workflows(workflow_ids=[wfid])) == 0

    # Test bulk delete
    wfids: list[str] = []
    for i in range(3):
        wfid = str(uuid.uuid4())
        wfids.append(wfid)
        with SetWorkflowID(wfid):
            assert simple_workflow(i) == i
    assert len(client.list_workflows(workflow_ids=wfids)) == 3
    client.delete_workflows(wfids)
    assert len(client.list_workflows(workflow_ids=wfids)) == 0


def _payload_counts(crawlos: CRAWLOS) -> tuple[int, int, int]:
    """(inputs, outputs, step checkpoints) currently stored."""
    with crawlos._sys_db.engine.begin() as c:
        return tuple(  # type: ignore[return-value]
            c.execute(sa.select(sa.func.count()).select_from(table)).scalar() or 0
            for table in (
                SystemSchema.workflow_input,
                SystemSchema.workflow_output,
                SystemSchema.operation_outputs,
            )
        )


def test_legacy_payload_rows_still_read(crawlos: CRAWLOS) -> None:
    """Payloads live only in the payload tables, but a row written before the split
    keeps them on workflow_status and every read path must still resolve it."""

    @CRAWLOS.workflow()
    def workflow(x: int) -> int:
        return x

    assert workflow(11) == 11
    workflow_id = CRAWLOS.list_workflows()[0].workflow_id
    ws, wi, wo = (
        SystemSchema.workflow_status,
        SystemSchema.workflow_input,
        SystemSchema.workflow_output,
    )

    with crawlos._sys_db.engine.begin() as c:
        legacy = c.execute(
            sa.select(ws.c.inputs, ws.c.output).where(ws.c.workflow_uuid == workflow_id)
        ).one()
        inputs = c.execute(
            sa.select(wi.c.inputs).where(wi.c.workflow_uuid == workflow_id)
        ).scalar_one()
        output = c.execute(
            sa.select(wo.c.output).where(wo.c.workflow_uuid == workflow_id)
        ).scalar_one()
    # No dual write: the legacy columns stay empty.
    assert tuple(legacy) == (None, None)
    assert inputs is not None and output is not None

    # Move the payloads onto the legacy columns: a pre-split row looks exactly like this.
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.update(ws)
            .where(ws.c.workflow_uuid == workflow_id)
            .values(inputs=inputs, output=output)
        )
        c.execute(sa.delete(wi).where(wi.c.workflow_uuid == workflow_id))
        c.execute(sa.delete(wo).where(wo.c.workflow_uuid == workflow_id))

    listed = CRAWLOS.list_workflows(workflow_ids=[workflow_id])[0]
    assert listed.input is not None
    assert listed.output == 11
    handle: WorkflowHandle[int] = CRAWLOS.retrieve_workflow(workflow_id)
    assert handle.get_result() == 11
    forked: WorkflowHandle[int] = CRAWLOS.fork_workflow(workflow_id, 1)
    assert forked.get_result() == 11

    # A round collects the legacy-only row with everything else and strands nothing.
    garbage_collect(
        crawlos,
        cutoff_epoch_timestamp_ms=int(time.time() * 1000) + 60_000,
        rows_threshold=None,
    )
    assert CRAWLOS.list_workflows() == []
    assert _payload_counts(crawlos) == (0, 0, 0)


def test_retention_lock_key_is_the_cross_sdk_contract(
    crawlos: CRAWLOS, skip_with_sqlite: None
) -> None:
    """Rounds in different languages have to contend for one lock, so both the key and
    the single-bigint form are a contract: changing either splits the lock silently,
    leaving every SDK collecting at once and none of them the wiser."""
    assert crawlos._sys_db.schema == "crawlos"
    with crawlos._sys_db.retention_lock() as held:
        assert held
        with crawlos._sys_db.engine.connect() as c:
            # objsubid 1 is the pg_try_advisory_lock(bigint) keyspace. The two-int
            # form lands in objsubid 2 and never contends with it, same bits or not.
            advisory = {
                ((int(classid) << 32) | int(objid), int(objsubid))
                for classid, objid, objsubid in c.execute(
                    sa.text(
                        "SELECT classid, objid, objsubid FROM pg_locks "
                        "WHERE locktype = 'advisory'"
                    )
                )
            }
    # The leading 8 bytes of SHA-256 over "crawlos.retention.crawlos", big-endian signed.
    assert (7208852302618897048, 1) in advisory


def test_payload_garbage_collection(
    crawlos: CRAWLOS, skip_with_sqlite_imprecise_time: None
) -> None:
    """Inputs, outputs and step checkpoints are all reclaimed once their status
    row is gone -- by the sweep, since operation_outputs has no foreign key to
    cascade from."""

    @CRAWLOS.step()
    def step(x: int) -> int:
        return x

    @CRAWLOS.workflow()
    def workflow(x: int) -> int:
        return step(x) + step(x)

    num_workflows = 5
    for i in range(num_workflows):
        assert workflow(i) == i * 2
    assert _payload_counts(crawlos) == (num_workflows, num_workflows, num_workflows * 2)

    # A cutoff in the past reaches nothing.
    assert crawlos._sys_db.garbage_collect_payloads(0) == (0, 0, 0)
    assert _payload_counts(crawlos) == (num_workflows, num_workflows, num_workflows * 2)

    # The advisory lock is what keeps two rounds from overlapping, so a round that
    # cannot take it must collect nothing at all. Postgres only: the base
    # implementation has no lock to contend for and always proceeds.
    if crawlos._sys_db.engine.dialect.name == "postgresql":
        with crawlos._sys_db.retention_lock() as held:
            assert held
            garbage_collect(crawlos, cutoff_epoch_timestamp_ms=None, rows_threshold=1)
        assert len(CRAWLOS.list_workflows()) == num_workflows
        assert _payload_counts(crawlos) == (
            num_workflows,
            num_workflows,
            num_workflows * 2,
        )

    # Collect all but the newest. One round does both halves: the status sweep
    # drops the rows and the payload sweep collects what it left behind.
    garbage_collect(crawlos, cutoff_epoch_timestamp_ms=None, rows_threshold=1)
    assert len(CRAWLOS.list_workflows()) == 1
    assert _payload_counts(crawlos) == (1, 1, 2)

    # The survivor keeps a readable result and its checkpoints, and stays forkable.
    workflow_id = CRAWLOS.list_workflows()[0].workflow_id
    expected = (num_workflows - 1) * 2
    handle: WorkflowHandle[int] = CRAWLOS.retrieve_workflow(workflow_id)
    assert handle.get_result() == expected
    assert CRAWLOS.list_workflows(workflow_ids=[workflow_id])[0].input is not None
    assert len(crawlos._sys_db.list_workflow_steps(workflow_id)) == 2
    forked: WorkflowHandle[int] = CRAWLOS.fork_workflow(workflow_id, 1)
    assert forked.get_result() == expected


def test_payload_gc_spares_a_straggler_then_reclaims_it(
    crawlos: CRAWLOS, skip_with_sqlite_imprecise_time: None
) -> None:
    """A workflow older than the cutoff that still has a status row keeps its
    payload across repeated rounds -- it may yet recover or be forked -- and is
    reclaimed once that row is gone."""
    event = threading.Event()
    started = threading.Event()

    @CRAWLOS.workflow()
    def workflow(x: int) -> int:
        return x

    @CRAWLOS.step()
    def checkpoint() -> int:
        return 1

    @CRAWLOS.workflow()
    def blocked_workflow() -> int:
        # A recorded step, so what the sweep spares covers the checkpoints a
        # replay would read and not only the inputs.
        checkpoint()
        started.set()
        # Bounded, so a failing assertion below can never park this thread and
        # hang shutdown on the join.
        event.wait(timeout=60)
        return 0

    handle = CRAWLOS.start_workflow(blocked_workflow)
    assert started.wait(timeout=30)

    def blocked_rows() -> tuple[int, int]:
        """(inputs, step checkpoints) still stored for the blocked workflow."""
        with crawlos._sys_db.engine.begin() as c:
            return tuple(  # type: ignore[return-value]
                c.execute(
                    sa.select(sa.func.count())
                    .select_from(table)
                    .where(table.c.workflow_uuid == handle.workflow_id)
                ).scalar()
                or 0
                for table in (
                    SystemSchema.workflow_input,
                    SystemSchema.operation_outputs,
                )
            )

    try:
        for i in range(4):
            assert workflow(i) == i

        garbage_collect(crawlos, cutoff_epoch_timestamp_ms=None, rows_threshold=1)
        # Its inputs survive even though its own output row does not exist yet.
        assert (
            crawlos._sys_db.list_workflows(
                workflow_ids=[handle.workflow_id], load_input=True
            )[0].input
            is not None
        )
        # A second round neither collects it nor disturbs what is left.
        before = _payload_counts(crawlos)
        garbage_collect(crawlos, cutoff_epoch_timestamp_ms=None, rows_threshold=1)
        assert _payload_counts(crawlos) == before
        # Inputs and the step checkpoint both survive, so a recovery of this
        # workflow would replay the step rather than run it again.
        assert blocked_rows() == (1, 1)
    finally:
        event.set()
    assert handle.get_result() == 0

    # Once the status row is gone the payload must go with it: nothing was marked,
    # so the ordinary sweep reaches it the moment it is an orphan.
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.delete(SystemSchema.workflow_status).where(
                SystemSchema.workflow_status.c.workflow_uuid == handle.workflow_id
            )
        )
    crawlos._sys_db.garbage_collect_payloads(int(time.time() * 1000) + 60_000)
    assert blocked_rows() == (0, 0)


def test_payloads_survive_while_their_status_row_does(crawlos: CRAWLOS) -> None:
    """One rule for every application now that retention is system-wide: the sweep
    spares the payloads of any workflow whose status row is still there."""

    @CRAWLOS.workflow()
    def workflow(x: int) -> int:
        return x

    assert workflow(1) == 1
    peer_id = f"peer-{uuid.uuid4()}"
    now = int(time.time() * 1000)
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.insert(SystemSchema.workflow_status).values(
                workflow_uuid=peer_id,
                status="SUCCESS",
                name="peer_workflow",
                application_name="a-different-application",
                created_at=now,
                updated_at=now,
                # Terminal rows carry completed_at, as ones written by CRAWLOS itself do
                completed_at=now,
            )
        )
        c.execute(
            sa.insert(SystemSchema.workflow_input).values(
                workflow_uuid=peer_id, inputs="{}", retention_timestamp=now
            )
        )

    crawlos._sys_db.garbage_collect_payloads(now + 60_000)
    with crawlos._sys_db.engine.begin() as c:
        assert (
            c.execute(
                sa.select(sa.func.count())
                .select_from(SystemSchema.workflow_input)
                .where(SystemSchema.workflow_input.c.workflow_uuid == peer_id)
            ).scalar()
            == 1
        )


def test_garbage_collection_spans_every_application(crawlos: CRAWLOS) -> None:
    """Retention is system-wide, so a round this application runs collects a peer
    application's old terminal workflow along with its payloads."""

    @CRAWLOS.workflow()
    def workflow(x: int) -> int:
        return x

    assert workflow(1) == 1
    peer_id = f"peer-{uuid.uuid4()}"
    now = int(time.time() * 1000)
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.insert(SystemSchema.workflow_status).values(
                workflow_uuid=peer_id,
                status="SUCCESS",
                name="peer_workflow",
                application_name="a-different-application",
                created_at=now,
                updated_at=now,
                # Terminal rows carry completed_at, as ones written by CRAWLOS itself do
                completed_at=now,
            )
        )
        c.execute(
            sa.insert(SystemSchema.workflow_input).values(
                workflow_uuid=peer_id, inputs="{}", retention_timestamp=now
            )
        )

    garbage_collect(crawlos, cutoff_epoch_timestamp_ms=now + 60_000, rows_threshold=None)

    with crawlos._sys_db.engine.begin() as c:
        assert (
            c.execute(
                sa.select(sa.func.count())
                .select_from(SystemSchema.workflow_status)
                .where(SystemSchema.workflow_status.c.workflow_uuid == peer_id)
            ).scalar()
            == 0
        )
        assert (
            c.execute(
                sa.select(sa.func.count())
                .select_from(SystemSchema.workflow_input)
                .where(SystemSchema.workflow_input.c.workflow_uuid == peer_id)
            ).scalar()
            == 0
        )


def _orphaned_status_rows(crawlos: CRAWLOS) -> tuple[int, int]:
    """Status rows whose payload the sweep should never have removed:
    (any row missing its inputs, terminal rows missing their output)."""
    ws, wi, wo = (
        SystemSchema.workflow_status,
        SystemSchema.workflow_input,
        SystemSchema.workflow_output,
    )
    with crawlos._sys_db.engine.begin() as c:
        missing_inputs = c.execute(
            sa.select(sa.func.count())
            .select_from(ws.outerjoin(wi, ws.c.workflow_uuid == wi.c.workflow_uuid))
            .where(wi.c.workflow_uuid.is_(None))
        ).scalar()
        missing_outputs = c.execute(
            sa.select(sa.func.count())
            .select_from(ws.outerjoin(wo, ws.c.workflow_uuid == wo.c.workflow_uuid))
            .where(ws.c.status.in_(["SUCCESS", "ERROR"]), wo.c.workflow_uuid.is_(None))
        ).scalar()
    return missing_inputs or 0, missing_outputs or 0


def test_payload_gc_never_orphans_a_status_row(
    crawlos: CRAWLOS, skip_with_sqlite_imprecise_time: None
) -> None:
    """Across a mixed population and repeated sweeps, no surviving status row
    ever loses the payload a reader could still ask for."""
    event = threading.Event()
    started = threading.Event()
    queue = Queue("payload_gc_queue", concurrency=1)

    @CRAWLOS.workflow()
    def finished(x: int) -> int:
        return x

    @CRAWLOS.workflow()
    def blocked() -> int:
        started.set()
        event.wait(timeout=60)
        return 0

    try:
        # The queue's one slot is held by the blocked workflow, so the enqueued work
        # cannot start mid-sweep and be collected out from under its own handle.
        handle = queue.enqueue(blocked)
        assert started.wait(timeout=30)
        for i in range(3):
            assert finished(i) == i
        with SetEnqueueOptions(deduplication_id=None):
            enqueued = [queue.enqueue(finished, 100 + i) for i in range(2)]
        for i in range(3, 6):
            assert finished(i) == i

        for _ in range(3):
            garbage_collect(crawlos, cutoff_epoch_timestamp_ms=None, rows_threshold=2)
            assert _orphaned_status_rows(crawlos) == (0, 0)
            # Enforced, not assumed: one of these starting would hang the handle below.
            assert all(
                crawlos._sys_db.list_workflows(workflow_ids=[h.workflow_id])[0].status
                == "ENQUEUED"
                for h in enqueued
            )

        # The blocked workflow's inputs survived every sweep, so it still runs.
        assert (
            crawlos._sys_db.list_workflows(
                workflow_ids=[handle.workflow_id], load_input=True
            )[0].input
            is not None
        )
    finally:
        event.set()
    assert handle.get_result() == 0
    for h in enqueued:
        assert h.get_result() >= 100
    assert _orphaned_status_rows(crawlos) == (0, 0)
