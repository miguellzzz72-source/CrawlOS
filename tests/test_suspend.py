"""recv(suspend=True) and sleep(suspend=True) are CRAWLOS Enterprise features: without
suspend mode the calls are refused. Waking a suspended recv is core: every send does it,
so a sender without suspend mode still wakes a workflow another process parked. The
operations themselves are tested in crawlos-enterprise."""

import uuid

import pytest
import sqlalchemy as sa

from crawlos import CRAWLOS, CRAWLOSClient, SetWorkflowID
from crawlos._error import CRAWLOSException, CRAWLOSWorkflowSuspendedError
from crawlos._outcome import NoResult
from crawlos._sys_db import WorkflowStatusString


def test_suspended_error_names_what_the_workflow_waits_on() -> None:
    assert (
        CRAWLOSWorkflowSuspendedError("w", "approve").message
        == "Workflow w suspended waiting on topic approve"
    )
    assert (
        CRAWLOSWorkflowSuspendedError("w", "__null__topic__").message
        == "Workflow w suspended waiting on a message with no topic"
    )
    assert (
        CRAWLOSWorkflowSuspendedError("w", None).message == "Workflow w suspended sleeping"
    )


def test_recv_suspend_is_refused_without_suspend_mode(crawlos: CRAWLOS) -> None:
    assert crawlos._sys_db.suspend is None

    @CRAWLOS.workflow()
    def waiter() -> str:
        return str(CRAWLOS.recv("topic", timeout_seconds=1, suspend=True))

    with SetWorkflowID(str(uuid.uuid4())):
        handle = CRAWLOS.start_workflow(waiter)
    with pytest.raises(CRAWLOSException, match="requires suspend mode"):
        handle.get_result()


def test_sleep_suspend_is_refused_without_suspend_mode(crawlos: CRAWLOS) -> None:
    assert crawlos._sys_db.suspend is None

    @CRAWLOS.workflow()
    def sleeper() -> None:
        CRAWLOS.sleep(1, suspend=True)

    with SetWorkflowID(str(uuid.uuid4())):
        handle = CRAWLOS.start_workflow(sleeper)
    with pytest.raises(CRAWLOSException, match="requires suspend mode"):
        handle.get_result()


@pytest.mark.asyncio
async def test_async_suspend_is_refused_without_suspend_mode(crawlos: CRAWLOS) -> None:
    assert crawlos._sys_db.suspend is None

    @CRAWLOS.workflow()
    async def waiter() -> str:
        return str(await CRAWLOS.recv_async("topic", timeout_seconds=1, suspend=True))

    @CRAWLOS.workflow()
    async def sleeper() -> None:
        await CRAWLOS.sleep_async(1, suspend=True)

    for wf in (waiter, sleeper):
        handle = await CRAWLOS.start_workflow_async(wf)
        with pytest.raises(CRAWLOSException, match="requires suspend mode"):
            await handle.get_result()


def test_send_wakes_suspended_receivers_without_suspend_mode(
    crawlos: CRAWLOS, client: CRAWLOSClient, skip_with_sharding: None
) -> None:
    """Parks workflows by hand, as crawlos-enterprise's recv would: a send on the awaited
    topic, from the application or a client, makes the receiver due (delay 0), and a
    send on another topic leaves it parked."""
    assert crawlos._sys_db.suspend is None
    sys_db = crawlos._sys_db
    ws = sys_db.tables.workflow_status
    deadline_ms = 2**62

    @CRAWLOS.workflow()
    def parked() -> None:
        pass

    def park(topic: str) -> str:
        wfid = str(uuid.uuid4())
        with SetWorkflowID(wfid):
            parked()
        with sys_db.engine.begin() as c:
            c.execute(
                sa.update(ws)
                .where(ws.c.workflow_uuid == wfid)
                .values(
                    status=WorkflowStatusString.SUSPENDED.value,
                    suspend_key=topic,
                    delay_until_epoch_ms=deadline_ms,
                )
            )
        return wfid

    def delay(wfid: str) -> int:
        with sys_db.engine.connect() as c:
            return int(
                c.execute(
                    sa.select(ws.c.delay_until_epoch_ms).where(
                        ws.c.workflow_uuid == wfid
                    )
                ).scalar_one()
            )

    by_app = park("approve")
    by_client = park("approve")
    CRAWLOS.send(by_app, "no", topic="other")
    assert delay(by_app) == deadline_ms
    CRAWLOS.send(by_app, "yes", topic="approve")
    assert delay(by_app) == 0
    client.send(by_client, "yes", topic="approve")
    assert delay(by_client) == 0


def test_parked_workflow_is_still_active(crawlos: CRAWLOS, skip_with_sharding: None) -> None:
    """Parks a workflow by hand on a queue: wait_first does not take it for complete, and
    queue listings still show it."""
    sys_db = crawlos._sys_db
    ws = sys_db.tables.workflow_status

    @CRAWLOS.workflow()
    def parked() -> None:
        pass

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        parked()
    with sys_db.engine.begin() as c:
        c.execute(
            sa.update(ws)
            .where(ws.c.workflow_uuid == wfid)
            .values(
                status=WorkflowStatusString.SUSPENDED.value,
                suspend_key="approve",
                delay_until_epoch_ms=2**62,
                queue_name="suspend-q",
            )
        )

    assert isinstance(sys_db.check_first_workflow_id([wfid]), NoResult)
    queued = CRAWLOS.list_queued_workflows(queue_name="suspend-q")
    assert [(w.workflow_id, w.status) for w in queued] == [
        (wfid, WorkflowStatusString.SUSPENDED.value)
    ]
