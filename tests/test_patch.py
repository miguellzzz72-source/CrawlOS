# mypy: disable-error-code="no-redef"
import logging

import pytest

from crawlos import CRAWLOS, CRAWLOSConfig
from crawlos._error import CRAWLOSUnexpectedStepError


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
