# mypy: disable-error-code="no-redef"
import asyncio
import logging
import uuid
from typing import Any, Coroutine

import pytest
import sqlalchemy as sa

from crawlos import CRAWLOS, CRAWLOSConfig, SetWorkflowID
from crawlos._crawlos import WorkflowHandleAsync, _get_crawlos_instance
from crawlos._error import CRAWLOSAwaitedWorkflowCancelledError, CRAWLOSUnexpectedStepError
from crawlos._schemas.system_database import SystemSchema

from .conftest import set_workflow_status


def test_patch(
    crawlos: CRAWLOS, config: CRAWLOSConfig, skip_with_sqlite_imprecise_time: None
) -> None:
    # Patching needs no flag: a fixed application_version is enough for every
    # deployment to recover and dequeue each other's workflows.
    CRAWLOS.destroy(destroy_registry=True)
    test_version = "test_version"
    config["application_version"] = test_version
    CRAWLOS(config=config)

    @CRAWLOS.step()
    def step_one() -> int:
        return 1

    @CRAWLOS.step()
    def step_two() -> int:
        return 2

    @CRAWLOS.step()
    def step_three() -> int:
        return 3

    @CRAWLOS.workflow()
    def workflow() -> int:
        a = step_one()
        b = step_two()
        return a + b

    CRAWLOS.launch()
    assert CRAWLOS.application_version == test_version

    # Register and run the first version of a workflow
    handle = CRAWLOS.start_workflow(workflow)
    v1_id = handle.workflow_id
    assert handle.get_result() == 3

    # Recreate CRAWLOS with a new (patched) version of a workflow
    CRAWLOS.destroy(destroy_registry=True)
    CRAWLOS(config=config)

    step_one = CRAWLOS.step()(step_one)
    step_two = CRAWLOS.step()(step_two)
    step_three = CRAWLOS.step()(step_three)

    @CRAWLOS.workflow()
    def workflow() -> int:
        if CRAWLOS.patch("v2"):
            a = step_three()
        else:
            a = step_one()
        b = step_two()
        return a + b

    CRAWLOS.launch()

    # Verify a new execution runs the post-patch workflow
    # and stores a patch marker
    handle = CRAWLOS.start_workflow(workflow)
    v2_id = handle.workflow_id
    assert handle.get_result() == 5
    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    assert len(CRAWLOS.list_workflow_steps(handle.workflow_id)) == 3
    assert steps[0]["function_name"] == "CRAWLOS.patch-v2"

    # Verify an execution containing the patch marker
    # can recover past the patch marker
    handle = CRAWLOS.fork_workflow(v2_id, 3)
    assert handle.get_result() == 5
    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    assert len(CRAWLOS.list_workflow_steps(handle.workflow_id)) == 3
    assert steps[0]["function_name"] == "CRAWLOS.patch-v2"

    # Verify an old execution runs the pre-patch workflow
    # and does not store a patch marker
    handle = CRAWLOS.fork_workflow(v1_id, 2)
    assert handle.get_result() == 3
    assert len(CRAWLOS.list_workflow_steps(handle.workflow_id)) == 2

    # Recreate CRAWLOS with a another (patched) version of a workflow
    CRAWLOS.destroy(destroy_registry=True)
    CRAWLOS(config=config)

    step_one = CRAWLOS.step()(step_one)
    step_two = CRAWLOS.step()(step_two)
    step_three = CRAWLOS.step()(step_three)

    @CRAWLOS.workflow()
    def workflow() -> int:
        if CRAWLOS.patch("v3"):
            a = step_two()
        elif CRAWLOS.patch("v2"):
            a = step_three()
        else:
            a = step_one()
        b = step_two()
        return a + b

    CRAWLOS.launch()

    # Verify a new execution runs the post-patch workflow
    # and stores a patch marker
    handle = CRAWLOS.start_workflow(workflow)
    v3_id = handle.workflow_id
    assert handle.get_result() == 4
    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    assert len(CRAWLOS.list_workflow_steps(handle.workflow_id)) == 3
    assert steps[0]["function_name"] == "CRAWLOS.patch-v3"

    # Verify an execution containing the v3 patch marker
    # recovers to v3
    handle = CRAWLOS.fork_workflow(v3_id, 3)
    assert handle.get_result() == 4
    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    assert len(CRAWLOS.list_workflow_steps(handle.workflow_id)) == 3
    assert steps[0]["function_name"] == "CRAWLOS.patch-v3"

    # Verify an execution containing the v2 patch marker
    # recovers to v2
    handle = CRAWLOS.fork_workflow(v2_id, 3)
    assert handle.get_result() == 5
    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    assert len(CRAWLOS.list_workflow_steps(handle.workflow_id)) == 3
    assert steps[0]["function_name"] == "CRAWLOS.patch-v2"

    # Verify a v1 execution recovers the pre-patch workflow
    # and does not store a patch marker
    handle = CRAWLOS.fork_workflow(v1_id, 2)
    assert handle.get_result() == 3
    assert len(CRAWLOS.list_workflow_steps(handle.workflow_id)) == 2

    # Now, let's deprecate the patch
    CRAWLOS.destroy(destroy_registry=True)
    CRAWLOS(config=config)

    step_one = CRAWLOS.step()(step_one)
    step_two = CRAWLOS.step()(step_two)
    step_three = CRAWLOS.step()(step_three)

    @CRAWLOS.workflow()
    def workflow() -> int:
        CRAWLOS.deprecate_patch("v3")
        a = step_two()
        b = step_two()
        return a + b

    CRAWLOS.launch()

    # Verify a new execution runs the final workflow
    # but does not store a patch marker
    handle = CRAWLOS.start_workflow(workflow)
    v4_id = handle.workflow_id
    assert handle.get_result() == 4
    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    assert len(CRAWLOS.list_workflow_steps(handle.workflow_id)) == 2

    # Verify an execution sans patch marker recovers correctly
    handle = CRAWLOS.fork_workflow(v4_id, 3)
    assert handle.get_result() == 4
    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    assert len(CRAWLOS.list_workflow_steps(handle.workflow_id)) == 2

    # Verify an execution containing the v3 patch marker
    # recovers to v3
    handle = CRAWLOS.fork_workflow(v3_id, 3)
    assert handle.get_result() == 4
    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    assert len(CRAWLOS.list_workflow_steps(handle.workflow_id)) == 3
    assert steps[0]["function_name"] == "CRAWLOS.patch-v3"

    # Verify an execution containing the v2 patch marker
    # cleanly fails
    handle = CRAWLOS.fork_workflow(v2_id, 3)
    with pytest.raises(CRAWLOSUnexpectedStepError):
        handle.get_result()

    # Verify a v1 execution cleanly fails
    handle = CRAWLOS.fork_workflow(v1_id, 2)
    with pytest.raises(CRAWLOSUnexpectedStepError):
        handle.get_result()

    # Finally, let's remove the patch
    CRAWLOS.destroy(destroy_registry=True)
    CRAWLOS(config=config)

    step_one = CRAWLOS.step()(step_one)
    step_two = CRAWLOS.step()(step_two)
    step_three = CRAWLOS.step()(step_three)

    @CRAWLOS.workflow()
    def workflow() -> int:
        a = step_two()
        b = step_two()
        return a + b

    CRAWLOS.launch()

    # Verify an execution from the deprecated patch works
    # sans patch marker
    handle = CRAWLOS.fork_workflow(v4_id, 3)
    assert handle.get_result() == 4
    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    assert len(CRAWLOS.list_workflow_steps(handle.workflow_id)) == 2

    # Verify an execution containing the v3 patch marker
    # cleanly fails
    handle = CRAWLOS.fork_workflow(v3_id, 3)
    with pytest.raises(CRAWLOSUnexpectedStepError):
        handle.get_result()

    # Verify an execution containing the v2 patch marker
    # cleanly fails
    handle = CRAWLOS.fork_workflow(v2_id, 3)
    with pytest.raises(CRAWLOSUnexpectedStepError):
        handle.get_result()

    # Verify a v1 execution cleanly fails
    handle = CRAWLOS.fork_workflow(v1_id, 2)
    with pytest.raises(CRAWLOSUnexpectedStepError):
        handle.get_result()


@pytest.mark.asyncio
async def test_patch_async(
    crawlos: CRAWLOS,
    config: CRAWLOSConfig,
    skip_with_sqlite_imprecise_time: None,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The deprecated flag still pins the application version, and says it is deprecated.
    CRAWLOS.destroy(destroy_registry=True)
    config["enable_patching"] = True
    caplog.set_level(logging.WARNING, "crawlos")
    monkeypatch.setattr(logging.getLogger("crawlos"), "propagate", True)
    CRAWLOS(config=config)
    assert "enable_patching is deprecated" in caplog.text

    @CRAWLOS.step()
    async def step_one() -> int:
        return 1

    @CRAWLOS.step()
    async def step_two() -> int:
        return 2

    @CRAWLOS.step()
    async def step_three() -> int:
        return 3

    @CRAWLOS.workflow()
    async def workflow() -> int:
        a = await step_one()
        b = await step_two()
        return a + b

    CRAWLOS.launch()

    # Register and run the first version of a workflow
    handle = await CRAWLOS.start_workflow_async(workflow)
    v1_id = handle.workflow_id
    assert await handle.get_result() == 3

    # Recreate CRAWLOS with a new (patched) version of a workflow
    CRAWLOS.destroy(destroy_registry=True)
    CRAWLOS(config=config)

    step_one = CRAWLOS.step()(step_one)
    step_two = CRAWLOS.step()(step_two)
    step_three = CRAWLOS.step()(step_three)

    @CRAWLOS.workflow()
    async def workflow() -> int:
        if await CRAWLOS.patch_async("v2"):
            a = await step_three()
        else:
            a = await step_one()
        b = await step_two()
        return a + b

    CRAWLOS.launch()
    assert CRAWLOS.application_version == "PATCHING_ENABLED"

    # Verify a new execution runs the post-patch workflow
    # and stores a patch marker
    handle = await CRAWLOS.start_workflow_async(workflow)
    assert await handle.get_result() == 5
    steps = await CRAWLOS.list_workflow_steps_async(handle.workflow_id)
    assert len(await CRAWLOS.list_workflow_steps_async(handle.workflow_id)) == 3
    assert steps[0]["function_name"] == "CRAWLOS.patch-v2"

    # Verify an old execution runs the pre-patch workflow
    # and does not store a patch marker
    handle = await CRAWLOS.fork_workflow_async(v1_id, 2)
    assert await handle.get_result() == 3
    assert len(await CRAWLOS.list_workflow_steps_async(handle.workflow_id)) == 2

    # Now, let's deprecate the patch
    CRAWLOS.destroy(destroy_registry=True)
    CRAWLOS(config=config)

    step_one = CRAWLOS.step()(step_one)
    step_two = CRAWLOS.step()(step_two)
    step_three = CRAWLOS.step()(step_three)

    @CRAWLOS.workflow()
    async def workflow() -> int:
        await CRAWLOS.deprecate_patch_async("v3")
        a = await step_two()
        b = await step_two()
        return a + b

    CRAWLOS.launch()

    # Verify a new execution runs the final workflow
    # but does not store a patch marker
    handle = await CRAWLOS.start_workflow_async(workflow)
    assert await handle.get_result() == 4
    steps = await CRAWLOS.list_workflow_steps_async(handle.workflow_id)
    assert len(await CRAWLOS.list_workflow_steps_async(handle.workflow_id)) == 2


def _simulate_crash_at(crawlos_instance: CRAWLOS, workflow_id: str, position: int) -> None:
    """Leave the history as a crash would while position was still running:
    its checkpoint gone, later ones in place, and the workflow pending."""
    sys_db = crawlos_instance._sys_db
    with sys_db.engine.begin() as c:
        c.execute(
            sa.delete(SystemSchema.operation_outputs).where(
                SystemSchema.operation_outputs.c.workflow_uuid == workflow_id,
                SystemSchema.operation_outputs.c.function_id == position,
            )
        )
    set_workflow_status(sys_db, workflow_id, "PENDING")


def test_patch_before_waiting_recv(crawlos: CRAWLOS, config: CRAWLOSConfig) -> None:
    # A recv checkpoints its timeout sleep, at the position after its own,
    # while it waits. A patch added before that recv finds the recv's position
    # empty on recovery; it must read the sleep past it as "already passed",
    # not insert a marker that shifts the recv onto the sleep's position.
    CRAWLOS.destroy(destroy_registry=True)
    config["application_version"] = "test_version"
    CRAWLOS(config=config)

    @CRAWLOS.step()
    def step_one() -> int:
        return 1

    @CRAWLOS.workflow()
    def workflow() -> str:
        step_one()
        return str(CRAWLOS.recv("approval", timeout_seconds=60))

    CRAWLOS.launch()

    # v1: step_one at 1, recv at 2, its timeout sleep at 3.
    v1_id = str(uuid.uuid4())
    with SetWorkflowID(v1_id):
        handle = CRAWLOS.start_workflow(workflow)
    CRAWLOS.send(v1_id, "first", topic="approval")
    assert handle.get_result() == "first"
    names = [s["function_name"] for s in CRAWLOS.list_workflow_steps(v1_id)]
    assert names[1:] == ["CRAWLOS.recv", "CRAWLOS.sleep"]

    # The process died while the recv waited: positions 1 and 3 recorded, 2 not.
    _simulate_crash_at(_get_crawlos_instance(), v1_id, 2)

    # v2 adds a patch between the step and the recv.
    CRAWLOS.destroy(destroy_registry=True)
    CRAWLOS(config=config)
    step_one = CRAWLOS.step()(step_one)
    patched_runs: list[str] = []

    @CRAWLOS.workflow()
    def workflow() -> str:
        step_one()
        if CRAWLOS.patch("before-wait"):
            patched_runs.append(str(CRAWLOS.workflow_id))
        return str(CRAWLOS.recv("approval", timeout_seconds=60))

    # Launch recovers the v1 execution, which resumes on the old path.
    CRAWLOS.launch()
    CRAWLOS.send(v1_id, "second", topic="approval")
    assert CRAWLOS.retrieve_workflow(v1_id).get_result() == "second"
    assert patched_runs == []
    names = [s["function_name"] for s in CRAWLOS.list_workflow_steps(v1_id)]
    assert names[1:] == ["CRAWLOS.recv", "CRAWLOS.sleep"]

    # A new execution takes the patch and records its marker before the recv.
    v2_id = str(uuid.uuid4())
    with SetWorkflowID(v2_id):
        handle = CRAWLOS.start_workflow(workflow)
    CRAWLOS.send(v2_id, "third", topic="approval")
    assert handle.get_result() == "third"
    assert patched_runs == [v2_id]
    names = [s["function_name"] for s in CRAWLOS.list_workflow_steps(v2_id)]
    assert names[1:] == ["CRAWLOS.patch-before-wait", "CRAWLOS.recv", "CRAWLOS.sleep"]


async def _wait_all(*aws: Coroutine[Any, Any, int]) -> int:
    done, pending = await CRAWLOS.asyncio_wait(
        list(aws), return_when=asyncio.ALL_COMPLETED
    )
    assert not pending
    return sum(t.result() for t in done)


async def _wait_for_checkpoint(workflow_id: str, name_suffix: str) -> None:
    for _ in range(200):
        steps = await CRAWLOS.list_workflow_steps_async(workflow_id)
        if any(s["function_name"].endswith(name_suffix) for s in steps):
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"no checkpoint named *{name_suffix} for {workflow_id}")


@pytest.mark.asyncio
async def test_patch_async_before_concurrent_steps(
    crawlos: CRAWLOS, config: CRAWLOSConfig
) -> None:
    # Concurrent steps take their positions up front and checkpoint in any
    # order, so an execution can stop with a later position recorded and an
    # earlier one empty. A patch added before them must treat the later
    # checkpoint as proof the execution passed that point on the old code.
    CRAWLOS.destroy(destroy_registry=True)
    config["application_version"] = "test_version"
    CRAWLOS(config=config)

    step_one_started = asyncio.Event()
    step_one_release = asyncio.Event()
    step_one_cancelled = asyncio.Event()

    @CRAWLOS.step(preemptible=True)
    async def step_one() -> int:
        step_one_started.set()
        try:
            await step_one_release.wait()
        except asyncio.CancelledError:
            step_one_cancelled.set()
            raise
        return 1

    @CRAWLOS.step()
    async def step_two() -> int:
        return 2

    @CRAWLOS.workflow()
    async def workflow() -> int:
        return await _wait_all(step_one(), step_two())

    CRAWLOS.launch()

    # v1: asyncio_wait takes position 1, the steps 2 and 3. step_two
    # checkpoints while step_one is still running, then the workflow is
    # cancelled, which preempts step_one: positions 1 and 2 stay empty.
    v1_id = str(uuid.uuid4())
    with SetWorkflowID(v1_id):
        handle = await CRAWLOS.start_workflow_async(workflow)
    await step_one_started.wait()
    await _wait_for_checkpoint(v1_id, "step_two")
    await CRAWLOS.cancel_workflow_async(v1_id)
    await step_one_cancelled.wait()
    with pytest.raises(CRAWLOSAwaitedWorkflowCancelledError):
        await handle.get_result()
    names = [s["function_name"] for s in await CRAWLOS.list_workflow_steps_async(v1_id)]
    assert len(names) == 1 and names[0].endswith("step_two")

    # v2 adds a patch before the concurrent steps.
    CRAWLOS.destroy(destroy_registry=True)
    CRAWLOS(config=config)
    step_one = CRAWLOS.step(preemptible=True)(step_one)
    step_two = CRAWLOS.step()(step_two)
    patched_runs: list[str] = []

    @CRAWLOS.workflow()
    async def workflow() -> int:
        if await CRAWLOS.patch_async("before-steps"):
            patched_runs.append(str(CRAWLOS.workflow_id))
        return await _wait_all(step_one(), step_two())

    CRAWLOS.launch()

    # Resumed on v2, the v1 execution stays on the old path: the wait and
    # step_one take positions 1 and 2, step_two replays at 3.
    step_one_release.set()
    resumed: WorkflowHandleAsync[int] = await CRAWLOS.resume_workflow_async(v1_id)
    assert await resumed.get_result() == 3
    assert patched_runs == []
    names = [s["function_name"] for s in await CRAWLOS.list_workflow_steps_async(v1_id)]
    assert len(names) == 3
    assert names[0] == "CRAWLOS.asyncio_wait"
    assert names[1].endswith("step_one")
    assert names[2].endswith("step_two")

    # A new execution takes the patch and records its marker first.
    v2_id = str(uuid.uuid4())
    with SetWorkflowID(v2_id):
        handle = await CRAWLOS.start_workflow_async(workflow)
    assert await handle.get_result() == 3
    assert patched_runs == [v2_id]
    names = [s["function_name"] for s in await CRAWLOS.list_workflow_steps_async(v2_id)]
    assert len(names) == 4
    assert names[0] == "CRAWLOS.patch-before-steps"
