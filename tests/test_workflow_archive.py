"""The system database's half of workflow archiving: which writes queue a workflow."""

import asyncio
import threading
import time
import uuid
from typing import Any, Callable, List, Optional, Tuple

import pytest
import sqlalchemy as sa

from crawlos import (
    CRAWLOS,
    CRAWLOSClient,
    CRAWLOSConfig,
    EnqueueOptions,
    SetWorkflowID,
    SetWorkflowTimeout,
    WorkflowHandle,
    _enterprise,
)
from crawlos._error import (
    CRAWLOSAwaitedWorkflowCancelledError,
    CRAWLOSException,
    CRAWLOSWorkflowArchiveNotConfiguredError,
)
from crawlos._schemas.system_database import SystemSchema

from .conftest import retry_until_success, using_sharding


def archive_pending(crawlos: CRAWLOS, workflow_id: str) -> Optional[bool]:
    ws = SystemSchema.workflow_status
    with crawlos._sys_db.engine.begin() as c:
        value = c.execute(
            sa.select(ws.c.archive_pending).where(ws.c.workflow_uuid == workflow_id)
        ).scalar()
    return None if value is None else bool(value)


@pytest.fixture()
def skip_with_sharding_here() -> None:
    if using_sharding():
        pytest.skip("Workflow archiving is not supported on a sharded system database")


def test_completions_unmarked_without_archive(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def ok() -> int:
        return 1

    @CRAWLOS.workflow()
    def fails() -> None:
        raise ValueError("no")

    assert ok() == 1
    with pytest.raises(ValueError):
        fails()
    for w in crawlos._sys_db.list_workflows():
        assert w.completed_at is not None
        assert archive_pending(crawlos, w.workflow_id) is None


def test_every_terminal_transition_marks(
    crawlos: CRAWLOS, skip_with_sharding_here: None
) -> None:
    crawlos._sys_db.archive_completions = True
    release = threading.Event()

    @CRAWLOS.workflow()
    def ok() -> int:
        return 1

    @CRAWLOS.workflow()
    def fails() -> None:
        raise ValueError("no")

    @CRAWLOS.workflow()
    def blocks() -> None:
        release.wait()

    @CRAWLOS.workflow()
    def sleeps() -> None:
        CRAWLOS.sleep(10)

    ok_handle = CRAWLOS.start_workflow(ok)
    ok_handle.get_result()
    assert archive_pending(crawlos, ok_handle.workflow_id) is True

    fail_handle = CRAWLOS.start_workflow(fails)
    with pytest.raises(ValueError):
        fail_handle.get_result()
    assert archive_pending(crawlos, fail_handle.workflow_id) is True

    # Cancelled, then resumed: resume clears the mark, completing sets it again.
    blocked = CRAWLOS.start_workflow(blocks)
    CRAWLOS.cancel_workflow(blocked.workflow_id)
    assert archive_pending(crawlos, blocked.workflow_id) is True
    release.set()
    with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
        blocked.get_result()
    resumed = CRAWLOS.resume_workflow(blocked.workflow_id)
    resumed.get_result()
    assert archive_pending(crawlos, blocked.workflow_id) is True

    # Rewinding clears it while the workflow runs again.
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.update(SystemSchema.workflow_status)
            .where(
                SystemSchema.workflow_status.c.workflow_uuid == ok_handle.workflow_id
            )
            .values(archive_pending=None)
        )
    rewound = CRAWLOS.rewind_workflow(ok_handle.workflow_id)
    rewound.get_result()
    assert archive_pending(crawlos, ok_handle.workflow_id) is True

    # A timeout cancels through the deadline sweep.
    with SetWorkflowTimeout(0.1):
        timed_out = CRAWLOS.start_workflow(sleeps)
    with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
        timed_out.get_result()
    retry_until_success(
        lambda: _assert(archive_pending(crawlos, timed_out.workflow_id) is True)
    )

    # Dead-lettering a workflow that ran out of recovery attempts.
    dead = CRAWLOS.start_workflow(ok)
    dead.get_result()
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.update(SystemSchema.workflow_status)
            .where(SystemSchema.workflow_status.c.workflow_uuid == dead.workflow_id)
            .values(status="PENDING", completed_at=None, archive_pending=None)
        )
    crawlos._sys_db.dead_letter_workflows([dead.workflow_id], min_recovery_attempts=0)
    status = CRAWLOS.get_workflow_status(dead.workflow_id)
    assert status is not None and status.status == "MAX_RECOVERY_ATTEMPTS_EXCEEDED"
    assert archive_pending(crawlos, dead.workflow_id) is True


def test_resume_clears_mark(crawlos: CRAWLOS, skip_with_sharding_here: None) -> None:
    crawlos._sys_db.archive_completions = True
    started = threading.Event()
    release = threading.Event()

    @CRAWLOS.workflow()
    def blocks() -> None:
        started.set()
        release.wait()

    handle = CRAWLOS.start_workflow(blocks)
    started.wait()
    CRAWLOS.cancel_workflow(handle.workflow_id)
    assert archive_pending(crawlos, handle.workflow_id) is True
    # Resumed while the cancelled execution still holds its thread: ENQUEUED, unmarked.
    crawlos._sys_db.archive_completions = False
    resumed = CRAWLOS.resume_workflow(handle.workflow_id)
    assert archive_pending(crawlos, handle.workflow_id) is None
    release.set()
    resumed.get_result()
    assert archive_pending(crawlos, handle.workflow_id) is None


def test_client_cancel_marks(
    config: CRAWLOSConfig, crawlos: CRAWLOS, client: CRAWLOSClient, skip_with_sharding_here: None
) -> None:
    release = threading.Event()

    @CRAWLOS.workflow()
    def blocks() -> None:
        release.wait()

    handle = CRAWLOS.start_workflow(blocks)
    client.cancel_workflow(handle.workflow_id)
    assert archive_pending(crawlos, handle.workflow_id) is None

    archiving = CRAWLOSClient(
        system_database_url=config["system_database_url"],
        workflow_archive=_FakeArchive(),
    )
    try:
        assert archiving._sys_db.archive_completions
        second = CRAWLOS.start_workflow(blocks)
        archiving.cancel_workflow(second.workflow_id)
        assert archive_pending(crawlos, second.workflow_id) is True
    finally:
        archiving.destroy()
        release.set()


def test_unclaimed_completions_unmarked(
    config: CRAWLOSConfig, crawlos: CRAWLOS, skip_with_sharding_here: None
) -> None:
    """No application owns an unclaimed workflow, so none archives it: its completion
    isn't marked, and retention collects it like any other."""
    archiving = CRAWLOSClient(
        system_database_url=config["system_database_url"],
        workflow_archive=_FakeArchive(),
    )
    try:
        options: EnqueueOptions = {
            "workflow_name": "never_run",
            "queue_name": "unserved",
        }
        unclaimed: WorkflowHandle[Any] = archiving.enqueue(options)
        claimed: WorkflowHandle[Any] = archiving.enqueue(
            {**options, "application_name": "some-app"}
        )
        for handle in (unclaimed, claimed):
            archiving.cancel_workflow(handle.workflow_id)
            status = CRAWLOS.get_workflow_status(handle.workflow_id)
            assert status is not None and status.status == "CANCELLED"
        assert archive_pending(crawlos, unclaimed.workflow_id) is None
        assert archive_pending(crawlos, claimed.workflow_id) is True
    finally:
        archiving.destroy()


class _FakeArchive:
    @property
    def archive_id(self) -> str:
        return "fake"


def _assert(condition: bool) -> None:
    assert condition


def test_migration_adds_column_and_index(crawlos: CRAWLOS) -> None:
    inspector = sa.inspect(crawlos._sys_db.engine)
    schema = None if crawlos._sys_db.engine.dialect.name == "sqlite" else "crawlos"
    columns = {c["name"] for c in inspector.get_columns("workflow_status", schema)}
    assert "archive_pending" in columns
    indexes = {
        i["name"]: i["column_names"]
        for i in inspector.get_indexes("workflow_status", schema)
    }
    assert indexes["idx_workflow_status_archive_pending"] == [
        "application_name",
        "completed_at",
        "workflow_uuid",
    ]


def test_import_archived_needs_an_archive(crawlos: CRAWLOS, client: CRAWLOSClient) -> None:
    with pytest.raises(CRAWLOSWorkflowArchiveNotConfiguredError):
        CRAWLOS.import_archived_workflow("wf", 1)
    with pytest.raises(CRAWLOSWorkflowArchiveNotConfiguredError):
        asyncio.run(CRAWLOS.import_archived_workflow_async("wf", 1))
    with pytest.raises(CRAWLOSWorkflowArchiveNotConfiguredError):
        client.import_archived_workflow("wf", 1)
    with pytest.raises(CRAWLOSWorkflowArchiveNotConfiguredError):
        asyncio.run(client.import_archived_workflow_async("wf", 1))


def test_import_archived_calls_enterprise(
    crawlos: CRAWLOS, monkeypatch: pytest.MonkeyPatch, skip_with_sharding_here: None
) -> None:
    @CRAWLOS.workflow()
    def work() -> int:
        return 5

    work()
    workflow_id = CRAWLOS.list_workflows()[0].workflow_id
    calls: List[Tuple[Any, ...]] = []

    class FakeEnterprise:
        @staticmethod
        def read_archived_workflow(*args: Any) -> Callable[[Any], None]:
            calls.append(args)
            return lambda conn: calls.append((conn,))

    monkeypatch.setattr(_enterprise, "load", lambda *a, **k: FakeEnterprise)
    archive = _FakeArchive()
    monkeypatch.setattr(crawlos, "_workflow_archive", archive)
    handle = CRAWLOS.import_archived_workflow(workflow_id, 123)
    assert calls == [(crawlos._sys_db, archive, workflow_id, 123), (None,)]
    assert handle.workflow_id == workflow_id and handle.get_result() == 5


def test_cockroach_client_refuses_archive(
    skip_with_sharding_here: None, skip_with_pg8000: None
) -> None:
    with pytest.raises(CRAWLOSException, match="not supported on CockroachDB"):
        CRAWLOSClient(
            system_database_url="cockroachdb://root@localhost:26257/unused",
            workflow_archive=_FakeArchive(),
        )


def test_sharded_client_refuses_archive() -> None:
    with pytest.raises(CRAWLOSException, match="not supported on a sharded"):
        CRAWLOSClient(
            system_database_url="postgresql://postgres:crawlos@localhost:5432/unused",
            sharding=True,
            workflow_archive=_FakeArchive(),
        )


def test_import_archived_async_reserves_both_steps_first(
    crawlos: CRAWLOS, monkeypatch: pytest.MonkeyPatch, skip_with_sharding_here: None
) -> None:
    @CRAWLOS.workflow()
    def archived() -> int:
        return 5

    archived()
    archived_id = CRAWLOS.list_workflows()[0].workflow_id

    class SlowEnterprise:
        @staticmethod
        def read_archived_workflow(*args: Any) -> Callable[[Any], None]:
            time.sleep(0.3)
            return lambda conn: None

    monkeypatch.setattr(_enterprise, "load", lambda *a, **k: SlowEnterprise)
    monkeypatch.setattr(crawlos, "_workflow_archive", _FakeArchive())

    @CRAWLOS.step()
    async def other_step() -> int:
        return 1

    @CRAWLOS.workflow()
    async def importer() -> int:
        async def other() -> int:
            await asyncio.sleep(0)
            return await other_step()

        _, x = await asyncio.gather(
            CRAWLOS.import_archived_workflow_async(archived_id, 1), other()
        )
        return int(x)

    importer_id = str(uuid.uuid4())
    with SetWorkflowID(importer_id):
        assert asyncio.run(importer()) == 1
    # The import's status read keeps the ID reserved next to it, however long it takes.
    names = [s["function_name"] for s in CRAWLOS.list_workflow_steps(importer_id)]
    assert names[:2] == ["CRAWLOS.importArchivedWorkflow", "CRAWLOS.getStatus"]


def test_cancelling_again_leaves_the_completion(
    crawlos: CRAWLOS, skip_with_sharding_here: None
) -> None:
    crawlos._sys_db.archive_completions = True
    started = threading.Event()
    release = threading.Event()

    @CRAWLOS.workflow()
    def blocks() -> None:
        started.set()
        release.wait()

    handle = CRAWLOS.start_workflow(blocks)
    try:
        _cancel_twice_and_check(crawlos, handle.workflow_id, started)
    finally:
        release.set()


def _cancel_twice_and_check(
    crawlos: CRAWLOS, workflow_id: str, started: threading.Event
) -> None:
    started.wait()
    CRAWLOS.cancel_workflow(workflow_id)
    first = CRAWLOS.get_workflow_status(workflow_id)
    assert first is not None and first.completed_at is not None
    # As the archiver leaves it once the cancellation is archived.
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.update(SystemSchema.workflow_status)
            .where(SystemSchema.workflow_status.c.workflow_uuid == workflow_id)
            .values(archive_pending=None)
        )
    CRAWLOS.cancel_workflow(workflow_id)
    again = CRAWLOS.get_workflow_status(workflow_id)
    assert again is not None and again.status == "CANCELLED"
    # Not a new completion, so nothing is queued to archive twice.
    assert again.completed_at == first.completed_at
    assert archive_pending(crawlos, workflow_id) is None
