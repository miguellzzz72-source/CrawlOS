import contextlib
import threading
import uuid
from typing import Any, Dict, Iterator, List, Optional, Tuple

import pytest
import sqlalchemy as sa
from sqlalchemy import event
from sqlalchemy.exc import OperationalError

from crawlos import CRAWLOS, CRAWLOSConfig, SetEnqueueOptions, SetWorkflowID
from crawlos import _crawlos as crawlos_module
from crawlos._error import (
    CRAWLOSNonExistentWorkflowsError,
    CRAWLOSWorkflowArchiveNotConfiguredError,
)
from crawlos._schemas.system_database import SystemSchema
from crawlos._workflow_archive import read_archived_workflow
from tests.conftest import reexecute_workflow_by_id, set_workflow_status, using_sqlite

QUEUE = "management_steps_queue"


def _transient_error() -> OperationalError:
    return OperationalError(
        statement=None,
        params=None,
        orig=BaseException("Connection lost"),
        connection_invalidated=True,
    )


def _steps(wfid: str) -> List[Tuple[int, str]]:
    return [
        (s["function_id"], s["function_name"]) for s in CRAWLOS.list_workflow_steps(wfid)
    ]


def _status(crawlos: CRAWLOS, wfid: str) -> Optional[str]:
    status = crawlos._sys_db.get_workflow_status(wfid)
    return None if status is None else status["status"]


def _forks_of(crawlos: CRAWLOS, wfid: str) -> List[str]:
    with crawlos._sys_db.engine.begin() as c:
        return list(
            c.execute(
                sa.select(SystemSchema.workflow_status.c.workflow_uuid).where(
                    SystemSchema.workflow_status.c.forked_from == wfid
                )
            ).scalars()
        )


def _fail_record_once(
    crawlos: CRAWLOS, monkeypatch: pytest.MonkeyPatch, function_name: str
) -> None:
    """Make the step record of function_name fail once, inside the call's transaction."""
    original = crawlos._sys_db._record_operation_result_txn
    armed = {"on": True}

    def record(*args: Any, **kwargs: Any) -> Any:
        if armed["on"] and args[0]["function_name"] == function_name:
            armed["on"] = False
            raise RuntimeError("crash before checkpoint commit")
        return original(*args, **kwargs)

    monkeypatch.setattr(crawlos._sys_db, "_record_operation_result_txn", record)


def _recover(crawlos: CRAWLOS, wfid: str) -> Any:
    set_workflow_status(crawlos._sys_db, wfid, "PENDING")
    handles = [h for h in CRAWLOS._recover_pending_workflows() if h.workflow_id == wfid]
    assert len(handles) == 1
    return handles[0].get_result()


def _delayed(fn: Any) -> str:
    with SetEnqueueOptions(delay_seconds=3600):
        return CRAWLOS.enqueue_workflow(QUEUE, fn).workflow_id


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_fork_commits_with_its_step(
    crawlos: CRAWLOS, monkeypatch: pytest.MonkeyPatch, mode: str, skip_with_sharding: None
) -> None:
    @CRAWLOS.step()
    def one() -> int:
        return 1

    @CRAWLOS.workflow()
    def target() -> int:
        return one() + one()

    target_id = str(uuid.uuid4())
    with SetWorkflowID(target_id):
        assert target() == 2

    @CRAWLOS.workflow()
    def forker() -> str:
        return CRAWLOS.fork_workflow(target_id, 2).workflow_id

    @CRAWLOS.workflow()
    async def forker_async() -> str:
        return (await CRAWLOS.fork_workflow_async(target_id, 2)).workflow_id

    _fail_record_once(crawlos, monkeypatch, "CRAWLOS.forkWorkflow")
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = CRAWLOS.start_workflow(forker if mode == "sync" else forker_async)
    with pytest.raises(RuntimeError, match="crash before checkpoint commit"):
        handle.get_result()
    # The failed record rolled the fork back with it.
    assert _forks_of(crawlos, target_id) == []
    assert _steps(wfid) == []

    fork_id = _recover(crawlos, wfid)
    assert _forks_of(crawlos, target_id) == [fork_id]
    assert _steps(wfid) == [(1, "CRAWLOS.forkWorkflow"), (2, "CRAWLOS.getStatus")]
    assert CRAWLOS.retrieve_workflow(fork_id).get_result() == 2

    # A replay returns the recorded fork and forks nothing more.
    assert reexecute_workflow_by_id(crawlos, wfid).get_result() == fork_id
    assert _forks_of(crawlos, target_id) == [fork_id]


def test_resume_commits_with_its_step(
    crawlos: CRAWLOS, monkeypatch: pytest.MonkeyPatch, skip_with_sharding: None
) -> None:
    CRAWLOS.register_queue(QUEUE, polling_interval_sec=0.1)
    runs = {"n": 0}

    @CRAWLOS.workflow()
    def target() -> str:
        runs["n"] += 1
        return "done"

    target_id = _delayed(target)
    CRAWLOS.cancel_workflow(target_id)
    assert _status(crawlos, target_id) == "CANCELLED"

    @CRAWLOS.workflow()
    def resumer() -> None:
        CRAWLOS.resume_workflow(target_id)

    _fail_record_once(crawlos, monkeypatch, "CRAWLOS.resumeWorkflow")
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = CRAWLOS.start_workflow(resumer)
    with pytest.raises(RuntimeError, match="crash before checkpoint commit"):
        handle.get_result()
    assert _status(crawlos, target_id) == "CANCELLED"

    _recover(crawlos, wfid)
    assert CRAWLOS.retrieve_workflow(target_id).get_result() == "done"
    assert _steps(wfid) == [(1, "CRAWLOS.resumeWorkflow")]
    assert runs["n"] == 1

    # A replay returns the recorded resume without resuming the target again.
    original = crawlos._sys_db.resume_workflows
    replayed = {"n": 0}

    def counting(*args: Any, **kwargs: Any) -> Any:
        replayed["n"] += 1
        return original(*args, **kwargs)

    monkeypatch.setattr(crawlos._sys_db, "resume_workflows", counting)
    reexecute_workflow_by_id(crawlos, wfid).get_result()
    assert replayed["n"] == 0
    assert runs["n"] == 1


def test_cancel_commits_with_its_step(
    crawlos: CRAWLOS, monkeypatch: pytest.MonkeyPatch, skip_with_sharding: None
) -> None:
    CRAWLOS.register_queue(QUEUE)

    @CRAWLOS.workflow()
    def target() -> None:
        pass

    target_id = _delayed(target)

    @CRAWLOS.workflow()
    def canceller() -> None:
        CRAWLOS.cancel_workflow(target_id)

    _fail_record_once(crawlos, monkeypatch, "CRAWLOS.cancelWorkflow")
    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = CRAWLOS.start_workflow(canceller)
    with pytest.raises(RuntimeError, match="crash before checkpoint commit"):
        handle.get_result()
    assert _status(crawlos, target_id) == "DELAYED"

    _recover(crawlos, wfid)
    assert _status(crawlos, target_id) == "CANCELLED"
    assert _steps(wfid) == [(1, "CRAWLOS.cancelWorkflow")]


@pytest.mark.parametrize("operation", ["fork", "rewind"])
def test_transient_error_in_the_transaction_is_retried(
    crawlos: CRAWLOS,
    monkeypatch: pytest.MonkeyPatch,
    operation: str,
    skip_with_sharding: None,
) -> None:
    @CRAWLOS.workflow()
    def target() -> str:
        return "target"

    target_id = str(uuid.uuid4())
    with SetWorkflowID(target_id):
        assert target() == "target"

    method = "fork_workflow" if operation == "fork" else "rewind_workflow"
    original = getattr(crawlos._sys_db, method)
    calls = {"n": 0}

    # Fails after the work ran on the step's connection, so the retry must find it rolled back.
    def flaky(*args: Any, **kwargs: Any) -> Any:
        result = original(*args, **kwargs)
        calls["n"] += 1
        if calls["n"] == 1:
            raise _transient_error()
        return result

    monkeypatch.setattr(crawlos._sys_db, method, flaky)

    @CRAWLOS.workflow()
    def manager() -> str:
        if operation == "fork":
            return CRAWLOS.fork_workflow(target_id, 1).workflow_id
        return CRAWLOS.rewind_workflow(target_id).workflow_id

    handle = CRAWLOS.start_workflow(manager)
    result_id = handle.get_result()
    assert calls["n"] == 2
    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    assert steps[0]["function_name"] == (
        "CRAWLOS.forkWorkflow" if operation == "fork" else "CRAWLOS.rewindWorkflow"
    )
    assert steps[0]["error"] is None
    if operation == "fork":
        assert _forks_of(crawlos, target_id) == [result_id]
    assert CRAWLOS.retrieve_workflow(result_id).get_result() == "target"


def test_a_lost_commit_acknowledgement_replays_the_recorded_step(
    crawlos: CRAWLOS, monkeypatch: pytest.MonkeyPatch, skip_with_sharding: None
) -> None:
    """The fork and its step commit, then the connection drops before the commit is
    acknowledged: the retry finds the recorded step and returns it, forking once."""

    @CRAWLOS.workflow()
    def target() -> str:
        return "target"

    target_id = str(uuid.uuid4())
    with SetWorkflowID(target_id):
        assert target() == "target"

    original_record = crawlos._sys_db._record_operation_result_txn
    recorded = threading.local()
    fired = {"n": 0}

    def record(*args: Any, **kwargs: Any) -> Any:
        if args[0]["function_name"] == "CRAWLOS.forkWorkflow":
            recorded.fork = True
        return original_record(*args, **kwargs)

    engine = crawlos._sys_db.engine
    real_begin = engine.begin

    @contextlib.contextmanager
    def begin(*args: Any, **kwargs: Any) -> Iterator[sa.Connection]:
        recorded.fork = False
        with real_begin(*args, **kwargs) as c:
            yield c
        # Committed: lose the acknowledgement once.
        if getattr(recorded, "fork", False) and fired["n"] == 0:
            fired["n"] += 1
            raise _transient_error()

    monkeypatch.setattr(crawlos._sys_db, "_record_operation_result_txn", record)
    monkeypatch.setattr(engine, "begin", begin)

    @CRAWLOS.workflow()
    def forker() -> str:
        return CRAWLOS.fork_workflow(target_id, 1).workflow_id

    handle = CRAWLOS.start_workflow(forker)
    fork_id = handle.get_result()
    assert fired["n"] == 1
    assert _forks_of(crawlos, target_id) == [fork_id]
    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    assert steps[0]["function_name"] == "CRAWLOS.forkWorkflow"
    assert steps[0]["error"] is None
    assert CRAWLOS.retrieve_workflow(fork_id).get_result() == "target"


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_a_failing_before_hook_is_recorded_and_replayed(
    crawlos: CRAWLOS, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """Work run ahead of the step's transaction (here the archive read, which fails with
    no archive configured) is the step's recorded error; a replay re-raises it unrun."""
    reads = {"n": 0}

    def counting(*args: Any, **kwargs: Any) -> Any:
        reads["n"] += 1
        return read_archived_workflow(*args, **kwargs)

    monkeypatch.setattr(crawlos_module, "read_archived_workflow", counting)

    @CRAWLOS.workflow()
    def importer() -> str:
        try:
            CRAWLOS.import_archived_workflow("never-archived", 1)
        except CRAWLOSWorkflowArchiveNotConfiguredError as e:
            return type(e).__name__
        return "imported"

    @CRAWLOS.workflow()
    async def importer_async() -> str:
        try:
            await CRAWLOS.import_archived_workflow_async("never-archived", 1)
        except CRAWLOSWorkflowArchiveNotConfiguredError as e:
            return type(e).__name__
        return "imported"

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = CRAWLOS.start_workflow(importer if mode == "sync" else importer_async)
    assert handle.get_result() == "CRAWLOSWorkflowArchiveNotConfiguredError"
    assert reads["n"] == 1
    steps = CRAWLOS.list_workflow_steps(wfid)
    assert [s["function_name"] for s in steps] == ["CRAWLOS.importArchivedWorkflow"]
    assert isinstance(steps[0]["error"], CRAWLOSWorkflowArchiveNotConfiguredError)

    result = reexecute_workflow_by_id(crawlos, wfid).get_result()
    assert result == "CRAWLOSWorkflowArchiveNotConfiguredError"
    assert reads["n"] == 1


def test_cascade_cancel_from_a_workflow(
    crawlos: CRAWLOS, monkeypatch: pytest.MonkeyPatch, skip_with_sharding: None
) -> None:
    release = threading.Event()
    root, child_a, child_b, grandchild = (str(uuid.uuid4()) for _ in range(4))
    started = {wfid: threading.Event() for wfid in (root, child_a, child_b, grandchild)}

    @CRAWLOS.step()
    def wait() -> None:
        assert release.wait(30)

    @CRAWLOS.workflow()
    def node(children: List[str]) -> None:
        for child in children:
            with SetWorkflowID(child):
                CRAWLOS.start_workflow(node, [grandchild] if child == child_a else [])
        started[CRAWLOS.workflow_id or ""].set()
        wait()

    @CRAWLOS.workflow()
    def canceller() -> None:
        CRAWLOS.cancel_workflow(root, cancel_children=True)

    try:
        with SetWorkflowID(root):
            CRAWLOS.start_workflow(node, [child_a, child_b])
        for event in started.values():
            assert event.wait(10)

        # The cascade is one transaction: a failure reading the last level undoes the levels above.
        original = crawlos._sys_db._direct_children_txn

        def failing(c: sa.Connection, ids: List[str]) -> List[str]:
            if ids == [grandchild]:
                raise RuntimeError("children read failed")
            return original(c, ids)

        with monkeypatch.context() as m:
            m.setattr(crawlos._sys_db, "_direct_children_txn", failing)
            with pytest.raises(RuntimeError, match="children read failed"):
                CRAWLOS.cancel_workflow(root, cancel_children=True)
        for wfid in started:
            assert _status(crawlos, wfid) == "PENDING"

        handle = CRAWLOS.start_workflow(canceller)
        handle.get_result()
        for wfid in started:
            assert _status(crawlos, wfid) == "CANCELLED"
        assert _steps(handle.workflow_id) == [(1, "CRAWLOS.cancelWorkflow")]
    finally:
        release.set()


@pytest.mark.parametrize("action", ["cancel", "resume", "delete"])
@pytest.mark.parametrize("where", ["workflow", "step"])
def test_workflow_cannot_target_itself(crawlos: CRAWLOS, action: str, where: str) -> None:
    calls = {"n": 0}

    def act(wfid: str) -> None:
        if action == "cancel":
            CRAWLOS.cancel_workflow(wfid)
        elif action == "resume":
            CRAWLOS.resume_workflow(wfid)
        else:
            CRAWLOS.delete_workflow(wfid)

    @CRAWLOS.step()
    def in_step() -> str:
        try:
            act(CRAWLOS.workflow_id or "")
        except ValueError as e:
            return str(e)
        return "allowed"

    @CRAWLOS.workflow()
    def self_targeting() -> str:
        calls["n"] += 1
        wfid = CRAWLOS.workflow_id or ""
        owner = crawlos._sys_db.get_workflow_owner(wfid)
        if where == "step":
            message = in_step()
        else:
            try:
                act(wfid)
                message = "allowed"
            except ValueError as e:
                message = str(e)
        # Neither the status nor the ownership changed.
        assert _status(crawlos, wfid) == "PENDING"
        assert crawlos._sys_db.get_workflow_owner(wfid) == owner
        return message

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        message = CRAWLOS.start_workflow(self_targeting).get_result()
    assert message == f"Workflow {wfid} cannot {action} itself"
    assert _status(crawlos, wfid) == "SUCCESS"
    steps = CRAWLOS.list_workflow_steps(wfid)
    assert len(steps) == 1
    if where == "workflow":
        # The refusal is the step's recorded answer.
        assert isinstance(steps[0]["error"], ValueError)
    else:
        assert steps[0]["output"] == message

    # A replay re-raises the recorded refusal without calling the operation again.
    method = {
        "cancel": "cancel_workflows",
        "resume": "resume_workflows",
        "delete": "delete_workflows",
    }[action]
    original = getattr(crawlos._sys_db, method)
    replayed = {"n": 0}

    def counting(*args: Any, **kwargs: Any) -> Any:
        replayed["n"] += 1
        return original(*args, **kwargs)

    setattr(crawlos._sys_db, method, counting)
    try:
        assert reexecute_workflow_by_id(crawlos, wfid).get_result() == message
    finally:
        delattr(crawlos._sys_db, method)
    assert replayed["n"] == 0
    assert calls["n"] == 2


@pytest.mark.asyncio
async def test_async_workflow_cannot_target_itself(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    async def self_targeting() -> List[str]:
        wfid = CRAWLOS.workflow_id or ""
        messages = []
        for call in (
            lambda: CRAWLOS.cancel_workflows_async([wfid]),
            lambda: CRAWLOS.resume_workflow_async(wfid),
            lambda: CRAWLOS.delete_workflows_async([wfid]),
        ):
            try:
                await call()
            except ValueError as e:
                messages.append(str(e))
        return messages

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = await CRAWLOS.start_workflow_async(self_targeting)
    assert await handle.get_result() == [
        f"Workflow {wfid} cannot cancel itself",
        f"Workflow {wfid} cannot resume itself",
        f"Workflow {wfid} cannot delete itself",
    ]
    steps = await CRAWLOS.list_workflow_steps_async(wfid)
    assert [s["function_name"] for s in steps] == [
        "CRAWLOS.cancelWorkflow",
        "CRAWLOS.resumeWorkflow",
        "CRAWLOS.deleteWorkflow",
    ]
    assert all(isinstance(s["error"], ValueError) for s in steps)


@pytest.mark.parametrize("action", ["cancel", "delete"])
def test_cascade_cannot_reach_the_caller(
    crawlos: CRAWLOS, action: str, skip_with_sharding: None
) -> None:
    release = threading.Event()
    sibling_started = threading.Event()
    root, sibling, caller = (str(uuid.uuid4()) for _ in range(3))

    @CRAWLOS.step()
    def wait() -> None:
        assert release.wait(30)

    @CRAWLOS.workflow()
    def sibling_workflow() -> str:
        sibling_started.set()
        wait()
        return "sibling"

    @CRAWLOS.workflow()
    def caller_workflow() -> str:
        try:
            if action == "cancel":
                CRAWLOS.cancel_workflow(root, cancel_children=True)
            else:
                CRAWLOS.delete_workflow(root, delete_children=True)
        except ValueError as e:
            message = str(e)
        else:
            message = "allowed"
        # Nothing in the tree changed.
        for wfid in (root, sibling, caller):
            assert _status(crawlos, wfid) == "PENDING"
        return message

    @CRAWLOS.workflow()
    def root_workflow() -> str:
        with SetWorkflowID(sibling):
            sibling_handle = CRAWLOS.start_workflow(sibling_workflow)
        assert sibling_started.wait(10)
        with SetWorkflowID(caller):
            message = CRAWLOS.start_workflow(caller_workflow).get_result()
        release.set()
        assert sibling_handle.get_result() == "sibling"
        return message

    try:
        with SetWorkflowID(root):
            message = CRAWLOS.start_workflow(root_workflow).get_result()
    finally:
        release.set()
    assert message == (
        f"Workflow {caller} cannot {action} itself: the cascade from an ancestor "
        "reaches it"
    )
    for wfid in (root, sibling, caller):
        assert _status(crawlos, wfid) == "SUCCESS"
    steps = CRAWLOS.list_workflow_steps(caller)
    assert [s["function_name"] for s in steps] == [
        "CRAWLOS.cancelWorkflow" if action == "cancel" else "CRAWLOS.deleteWorkflow"
    ]
    assert isinstance(steps[0]["error"], ValueError)


def test_update_missing_workflow_attributes_is_recorded(crawlos: CRAWLOS) -> None:
    missing_id = str(uuid.uuid4())

    @CRAWLOS.workflow()
    def updater() -> str:
        try:
            CRAWLOS.update_workflow_attributes(missing_id, {"a": 1})
        except CRAWLOSNonExistentWorkflowsError:
            return "missing"
        return "updated"

    @CRAWLOS.workflow()
    def target() -> None:
        pass

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        assert CRAWLOS.start_workflow(updater).get_result() == "missing"
    steps = CRAWLOS.list_workflow_steps(wfid)
    assert [s["function_name"] for s in steps] == ["CRAWLOS.updateWorkflowAttributes"]
    assert isinstance(steps[0]["error"], CRAWLOSNonExistentWorkflowsError)

    # Once the workflow exists, a replay still re-raises the recorded error.
    with SetWorkflowID(missing_id):
        target()
    assert reexecute_workflow_by_id(crawlos, wfid).get_result() == "missing"
    status = CRAWLOS.get_workflow_status(missing_id)
    assert status is not None and status.attributes is None


def _management_workflow(crawlos: CRAWLOS) -> Tuple[Any, Any]:
    """A workflow making every write management call, and the workflows it targets."""

    @CRAWLOS.step()
    def one() -> int:
        return 1

    @CRAWLOS.workflow()
    def target() -> int:
        return one()

    def done() -> str:
        wfid = str(uuid.uuid4())
        with SetWorkflowID(wfid):
            target()
        return wfid

    def ids() -> Dict[str, str]:
        delayed = _delayed(target)
        cancelled = _delayed(target)
        CRAWLOS.cancel_workflow(cancelled)
        return {
            "delayed": delayed,
            "cancelled": cancelled,
            "forked": done(),
            "rewound": done(),
            "deleted": done(),
            "queue": f"q-{uuid.uuid4()}",
        }

    @CRAWLOS.workflow()
    def manager(t: Dict[str, str]) -> None:
        CRAWLOS.register_queue(t["queue"])
        CRAWLOS.set_workflow_delay(t["delayed"], delay_seconds=7200)
        CRAWLOS.update_workflow_attributes(t["delayed"], {"k": "v"})
        CRAWLOS.cancel_workflow(t["delayed"])
        CRAWLOS.resume_workflow(t["cancelled"])
        CRAWLOS.cancel_workflows([t["cancelled"]])
        CRAWLOS.resume_workflows([t["cancelled"]])
        CRAWLOS.fork_workflow(t["forked"], 2)
        CRAWLOS.rewind_workflow(t["rewound"])
        CRAWLOS.delete_workflows([t["deleted"]])
        CRAWLOS.delete_queue(t["queue"])

    @CRAWLOS.workflow()
    async def manager_async(t: Dict[str, str]) -> None:
        await CRAWLOS.register_queue_async(t["queue"])
        await CRAWLOS.set_workflow_delay_async(t["delayed"], delay_seconds=7200)
        await CRAWLOS.update_workflow_attributes_async(t["delayed"], {"k": "v"})
        await CRAWLOS.cancel_workflow_async(t["delayed"])
        await CRAWLOS.resume_workflow_async(t["cancelled"])
        await CRAWLOS.cancel_workflows_async([t["cancelled"]])
        await CRAWLOS.resume_workflows_async([t["cancelled"]])
        await CRAWLOS.fork_workflow_async(t["forked"], 2)
        await CRAWLOS.rewind_workflow_async(t["rewound"])
        await CRAWLOS.delete_workflow_async(t["deleted"])
        await CRAWLOS.delete_queue_async(t["queue"])

    return (lambda: (manager, ids())), (lambda: (manager_async, ids()))


# The step IDs and names these calls record, which workflow histories depend on.
PINNED_STEPS = [
    (1, "CRAWLOS.registerQueue"),
    (2, "CRAWLOS.setWorkflowDelay"),
    (3, "CRAWLOS.updateWorkflowAttributes"),
    (4, "CRAWLOS.cancelWorkflow"),
    (5, "CRAWLOS.resumeWorkflow"),
    (6, "CRAWLOS.cancelWorkflow"),
    (7, "CRAWLOS.resumeWorkflow"),
    (8, "CRAWLOS.forkWorkflow"),
    (9, "CRAWLOS.getStatus"),
    (10, "CRAWLOS.rewindWorkflow"),
    (11, "CRAWLOS.deleteWorkflow"),
    (12, "CRAWLOS.deleteQueue"),
]


@pytest.mark.parametrize("variant", ["sync", "async"])
def test_management_step_ids_and_names(crawlos: CRAWLOS, variant: str) -> None:
    CRAWLOS.register_queue(QUEUE)
    sync_setup, async_setup = _management_workflow(crawlos)
    manager, targets = (sync_setup if variant == "sync" else async_setup)()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        CRAWLOS.start_workflow(manager, targets).get_result()
    steps = CRAWLOS.list_workflow_steps(wfid)
    assert [(s["function_id"], s["function_name"]) for s in steps] == PINNED_STEPS
    assert all(s["error"] is None for s in steps)
    # Every call but the queue registration, the fork and its status read returns None.
    returning = ("CRAWLOS.registerQueue", "CRAWLOS.forkWorkflow", "CRAWLOS.getStatus")
    assert all(
        s["output"] is None for s in steps if s["function_name"] not in returning
    )
    assert len(_forks_of(crawlos, targets["forked"])) == 1

    # A replay performs none of them again.
    assert reexecute_workflow_by_id(crawlos, wfid).get_result() is None
    assert _steps(wfid) == PINNED_STEPS
    assert len(_forks_of(crawlos, targets["forked"])) == 1


@pytest.mark.parametrize("variant", ["sync", "async"])
def test_management_calls_open_no_second_transaction(
    crawlos: CRAWLOS, monkeypatch: pytest.MonkeyPatch, variant: str
) -> None:
    """A call holding its step's transaction must do all its reads on that connection:
    a second checkout from the pool can wait forever once every connection is held."""
    CRAWLOS.register_queue(QUEUE)
    sync_setup, async_setup = _management_workflow(crawlos)
    manager, targets = (sync_setup if variant == "sync" else async_setup)()

    # Counts real pool checkouts, so a second connection through begin() or connect() shows.
    engine = crawlos._sys_db.engine
    held = threading.local()
    nested: List[str] = []

    def on_checkout(*_: Any) -> None:
        if getattr(held, "in_step", False):
            if getattr(held, "n", 0) > 0:
                nested.append(threading.current_thread().name)
            held.n = getattr(held, "n", 0) + 1

    def on_checkin(*_: Any) -> None:
        if getattr(held, "in_step", False):
            held.n = max(getattr(held, "n", 0) - 1, 0)

    real_call = crawlos._sys_db.call_txn_as_step

    def call_txn_as_step(*args: Any, **kwargs: Any) -> Any:
        held.in_step, held.n = True, 0
        try:
            return real_call(*args, **kwargs)
        finally:
            held.in_step = False

    monkeypatch.setattr(crawlos._sys_db, "call_txn_as_step", call_txn_as_step)
    event.listen(engine, "checkout", on_checkout)
    event.listen(engine, "checkin", on_checkin)
    try:
        wfid = str(uuid.uuid4())
        with SetWorkflowID(wfid):
            CRAWLOS.start_workflow(manager, targets).get_result()
    finally:
        event.remove(engine, "checkout", on_checkout)
        event.remove(engine, "checkin", on_checkin)
    assert _steps(wfid) == PINNED_STEPS
    assert nested == []


def test_concurrent_register_queue_with_a_small_pool(
    config: CRAWLOSConfig, cleanup_test_databases: None
) -> None:
    """As many workflows as pool connections register queues at once, each holding a
    connection for its step: none may need a second one."""
    if using_sqlite():
        pytest.skip("the system database pool size applies to Postgres")
    CRAWLOS.destroy(destroy_registry=True)
    pool_size = 2
    CRAWLOS(config={**config, "sys_db_pool_size": pool_size})

    @CRAWLOS.workflow()
    def registrar(name: str) -> str:
        return CRAWLOS.register_queue(name).name

    CRAWLOS.launch()
    try:
        names = [f"small_pool_{uuid.uuid4().hex[:8]}" for _ in range(pool_size)]
        results: Dict[str, str] = {}

        def run(name: str) -> None:
            results[name] = CRAWLOS.start_workflow(registrar, name).get_result()

        # Daemon, so a hang fails the test without blocking pytest's exit.
        threads = [threading.Thread(target=run, args=(n,), daemon=True) for n in names]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        assert not any(t.is_alive() for t in threads), "register_queue hung"
        assert results == {n: n for n in names}
    finally:
        CRAWLOS.destroy(destroy_registry=True)
