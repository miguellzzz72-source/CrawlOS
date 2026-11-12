"""Public CRAWLOS methods called from a workflow are either checkpointed as steps,
refused, or deterministic. These tests cover the methods that used to be none
of the three."""

import asyncio
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Tuple

import pytest
from sqlalchemy.exc import DBAPIError

import crawlos._crawlos as crawlos_module
from crawlos import CRAWLOS, CRAWLOSConfig, Queue
from crawlos._context import get_local_crawlos_context, snapshot_step_context
from crawlos._error import CRAWLOSException
from crawlos._registrations import get_crawlos_func_name
from crawlos._serialization import CRAWLOSPortableJSONSerializer, DefaultSerializer

OTHER_APP = "durability-other-app"


def steps_of(workflow_id: str) -> List[Tuple[int, str]]:
    return [
        (s["function_id"], s["function_name"])
        for s in CRAWLOS.list_workflow_steps(workflow_id)
    ]


async def steps_of_async(workflow_id: str) -> List[Tuple[int, str]]:
    steps = await CRAWLOS.list_workflow_steps_async(workflow_id)
    return [(s["function_id"], s["function_name"]) for s in steps]


def dropped_connection() -> DBAPIError:
    return DBAPIError(
        "SELECT 1", None, Exception("connection dropped"), connection_invalidated=True
    )


def fail_once_in_workflows(
    monkeypatch: pytest.MonkeyPatch, crawlos: CRAWLOS, *names: str
) -> Dict[str, int]:
    """Make each system database method drop its connection once when a workflow calls
    it, leaving CRAWLOS's own background callers alone. Returns the failures left."""
    remaining = {name: 1 for name in names}
    for name in names:

        def flaky(
            *args: Any,
            _name: str = name,
            _real: Any = getattr(crawlos._sys_db, name),
            **kwargs: Any,
        ) -> Any:
            ctx = get_local_crawlos_context()
            if ctx is not None and ctx.is_within_workflow() and remaining[_name] > 0:
                remaining[_name] -= 1
                raise dropped_connection()
            return _real(*args, **kwargs)

        monkeypatch.setattr(crawlos._sys_db, name, flaky)
    return remaining


def queue_fields(queue: Queue) -> Dict[str, Any]:
    # The checkpointed configuration, read from the fields: the public getters
    # re-read the live row, which would hide what the checkpoint restored.
    return {
        "name": queue.name,
        "application_name": queue.application_name,
        "concurrency": queue._concurrency,
        "worker_concurrency": queue._worker_concurrency,
        "limiter": queue._limiter,
        "partition_concurrency": queue._partition_concurrency,
        "partition_worker_concurrency": queue._partition_worker_concurrency,
        "partition_limiter": queue._partition_limiter,
        "polling_interval_sec": queue._polling_interval_sec,
        "database_backed_queue": queue.database_backed_queue,
    }


@pytest.mark.parametrize(
    "make_serializer",
    [
        pytest.param(DefaultSerializer, id="pickle"),
        pytest.param(CRAWLOSPortableJSONSerializer, id="portable_json"),
    ],
)
def test_queue_api_is_checkpointed(
    config: CRAWLOSConfig, cleanup_test_databases: None, make_serializer: Any
) -> None:
    # Queues are checkpointed as plain data, so every serializer stores them.
    CRAWLOS.destroy(destroy_registry=True)
    config["serializer"] = make_serializer()
    crawlos = CRAWLOS(config=config)
    CRAWLOS.launch()
    try:
        queue_name = f"durable-q-{uuid.uuid4()}"
        params: Dict[str, Any] = {
            "global_concurrency": 7,
            "worker_concurrency": 3,
            "limiter": {"limit": 5, "period": 1.5},
            "polling_interval_sec": 0.25,
        }
        fields = {
            "name": queue_name,
            "application_name": crawlos._sys_db.app_name,
            "concurrency": 7,
            "worker_concurrency": 3,
            "limiter": {"limit": 5, "period": 1.5},
            "partition_concurrency": None,
            "partition_worker_concurrency": None,
            "partition_limiter": None,
            "polling_interval_sec": 0.25,
            "database_backed_queue": True,
        }

        @CRAWLOS.workflow()
        def child(x: int) -> int:
            return x

        @CRAWLOS.workflow()
        def queue_workflow() -> List[Any]:
            # A validation error raises before the call takes a step ID.
            with pytest.raises(ValueError):
                CRAWLOS.register_queue("_crawlos_reserved")
            registered = CRAWLOS.register_queue(queue_name, **params)
            # A plain read that takes no step.
            CRAWLOS.retrieve_queue(queue_name)
            result = registered.enqueue(child, 3).get_result()
            listed = [
                queue_fields(q) for q in CRAWLOS.list_queues() if q.name == queue_name
            ]
            CRAWLOS.delete_queue(queue_name)
            return [queue_fields(registered), listed, result]

        expected = [fields, [fields], 3]
        expected_steps = [
            (1, "CRAWLOS.registerQueue"),
            (2, get_crawlos_func_name(child)),
            (3, "CRAWLOS.getResult"),
            (4, "CRAWLOS.listQueues"),
            (5, "CRAWLOS.deleteQueue"),
        ]
        handle = CRAWLOS.start_workflow(queue_workflow)
        assert handle.get_result() == expected
        assert steps_of(handle.workflow_id) == expected_steps
        assert CRAWLOS.retrieve_queue(queue_name) is None

        # The queue is gone, so a replay can only get these fields from the checkpoints.
        forked = CRAWLOS.fork_workflow(handle.workflow_id, 5)
        assert forked.get_result() == expected
        assert steps_of(forked.workflow_id) == expected_steps

        # Replaying registerQueue returns a queue that still enqueues.
        CRAWLOS.register_queue(queue_name, **params)
        forked = CRAWLOS.fork_workflow(handle.workflow_id, 2)
        assert forked.get_result() == expected
        steps = CRAWLOS.list_workflow_steps(forked.workflow_id)
        child_status = CRAWLOS.get_workflow_status(str(steps[1]["child_workflow_id"]))
        assert child_status is not None and child_status.queue_name == queue_name
    finally:
        CRAWLOS.destroy(destroy_registry=True)


@pytest.mark.asyncio
async def test_queue_api_async_is_checkpointed(
    crawlos: CRAWLOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    queue_name = f"durable-q-{uuid.uuid4()}"
    other_queue = f"durable-q-{uuid.uuid4()}"
    crawlos._sys_db.upsert_queue(
        name=other_queue,
        concurrency=None,
        worker_concurrency=None,
        rate_limit_max=None,
        rate_limit_period_sec=None,
        polling_interval_sec=1.0,
        update_existing=True,
        application_name=OTHER_APP,
    )
    # Steps retry a dropped connection rather than record it as their result.
    remaining = fail_once_in_workflows(
        monkeypatch, crawlos, "upsert_queue", "list_queues", "delete_queue"
    )
    # A partitioned queue, so the partition fields go through the checkpoint too.
    fields = {
        "name": queue_name,
        "application_name": crawlos._sys_db.app_name,
        "concurrency": 3,
        "worker_concurrency": 2,
        "limiter": None,
        "partition_concurrency": 2,
        "partition_worker_concurrency": 1,
        "partition_limiter": {"limit": 4, "period": 2.5},
        "polling_interval_sec": 0.5,
        "database_backed_queue": True,
    }

    @CRAWLOS.workflow()
    async def queue_workflow() -> Tuple[Dict[str, Any], List[Dict[str, Any]], str]:
        # Another application's queue makes this fail, and the error is recorded.
        try:
            await CRAWLOS.register_queue_async(other_queue)
            collision = ""
        except CRAWLOSException as e:
            collision = str(e)
        registered = await CRAWLOS.register_queue_async(
            queue_name,
            global_concurrency=3,
            worker_concurrency=2,
            partition_concurrency=2,
            partition_worker_concurrency=1,
            partition_limiter={"limit": 4, "period": 2.5},
            polling_interval_sec=0.5,
        )
        # A plain read that takes no step.
        await CRAWLOS.retrieve_queue_async(queue_name)
        listed = [
            queue_fields(q)
            for q in await CRAWLOS.list_queues_async()
            if q.name == queue_name
        ]
        await CRAWLOS.delete_queue_async(queue_name)
        return queue_fields(registered), listed, collision

    handle = await CRAWLOS.start_workflow_async(queue_workflow)
    result = await handle.get_result()
    assert result[:2] == (fields, [fields])
    assert "already registered by application" in result[2]
    expected_steps = [
        (1, "CRAWLOS.registerQueue"),
        (2, "CRAWLOS.registerQueue"),
        (3, "CRAWLOS.listQueues"),
        (4, "CRAWLOS.deleteQueue"),
    ]
    assert await steps_of_async(handle.workflow_id) == expected_steps
    steps = await CRAWLOS.list_workflow_steps_async(handle.workflow_id)
    assert steps[0]["error"] is not None
    assert remaining == {"upsert_queue": 0, "list_queues": 0, "delete_queue": 0}
    assert all(s["error"] is None for s in steps[1:])

    # Outside a workflow the same calls fail fast instead of retrying.
    def always_drops(*args: Any, **kwargs: Any) -> Any:
        raise dropped_connection()

    real_list_queues = crawlos._sys_db.list_queues
    monkeypatch.setattr(crawlos._sys_db, "list_queues", always_drops)
    with pytest.raises(DBAPIError):
        await asyncio.wait_for(CRAWLOS.list_queues_async(), timeout=5)
    monkeypatch.setattr(crawlos._sys_db, "list_queues", real_list_queues)

    # With both queues gone, a replay returns the recorded results, including the
    # recorded error, instead of registering the other queue.
    await CRAWLOS.delete_queue_async(other_queue)
    forked = await CRAWLOS.fork_workflow_async(handle.workflow_id, 4)
    assert await forked.get_result() == result
    assert await steps_of_async(forked.workflow_id) == expected_steps
    assert await CRAWLOS.retrieve_queue_async(other_queue) is None


def test_application_version_api_is_checkpointed(
    crawlos: CRAWLOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    current = CRAWLOS.application_version
    # The read step retries a dropped connection rather than record it.
    remaining = fail_once_in_workflows(monkeypatch, crawlos, "list_application_versions")

    @CRAWLOS.step()
    def promote() -> None:
        CRAWLOS.set_latest_application_version(current)

    @CRAWLOS.workflow()
    def version_workflow() -> Tuple[int, str, int]:
        # Promoting a version is refused in a workflow body, before it takes a step
        # ID, but allowed in a step.
        with pytest.raises(
            CRAWLOSException, match="CRAWLOS.set_latest_application_version cannot be called"
        ):
            CRAWLOS.set_latest_application_version(current)
        promote()
        listed_at = next(
            v["version_timestamp"]
            for v in CRAWLOS.list_application_versions()
            if v["version_name"] == current
        )
        latest = CRAWLOS.get_latest_application_version()
        return listed_at, latest["version_name"], latest["version_timestamp"]

    handle = CRAWLOS.start_workflow(version_workflow)
    result = handle.get_result()
    promoted_at = result[2]
    assert result == (promoted_at, current, promoted_at)
    expected_steps = [
        (1, get_crawlos_func_name(promote)),
        (2, "CRAWLOS.listApplicationVersions"),
        (3, "CRAWLOS.getLatestApplicationVersion"),
    ]
    assert steps_of(handle.workflow_id) == expected_steps
    assert remaining == {"list_application_versions": 0}

    # Replaying every step does not promote the version again.
    time.sleep(0.01)
    forked = CRAWLOS.fork_workflow(handle.workflow_id, 4)
    assert forked.get_result() == result
    assert steps_of(forked.workflow_id) == expected_steps
    assert CRAWLOS.get_latest_application_version()["version_timestamp"] == promoted_at

    # Once the live timestamp moves, a full replay can only return the old one
    # from the recorded reads.
    CRAWLOS.set_latest_application_version(current)
    assert CRAWLOS.get_latest_application_version()["version_timestamp"] > promoted_at
    forked = CRAWLOS.fork_workflow(handle.workflow_id, 4)
    assert forked.get_result() == result


@pytest.mark.asyncio
async def test_concurrent_async_calls_number_steps_in_call_order(
    crawlos: CRAWLOS, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Every async variant must claim its step ID on the event loop. A claim from a
    # worker thread is delayed, so it lands after every claim made on the loop in
    # the meantime; the gather ends with an extra on-loop claim so even its last
    # variant has a later claim to land behind.
    def snapshot_delayed_off_loop(*args: Any, **kwargs: Any) -> Any:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            time.sleep(0.2)
        return snapshot_step_context(*args, **kwargs)

    monkeypatch.setattr(crawlos_module, "snapshot_step_context", snapshot_delayed_off_loop)

    @CRAWLOS.workflow()
    def target_workflow(scheduled_at: datetime, ctx: Any) -> None:
        pass

    schedule_name = f"durable-sched-{uuid.uuid4()}"
    queue_name = f"sched-q-{uuid.uuid4()}"
    await CRAWLOS.register_queue_async(queue_name)

    @CRAWLOS.workflow()
    async def concurrent_workflow() -> str:
        # Validation errors and refusals raise before the calls take a step ID.
        with pytest.raises(ValueError):
            await CRAWLOS.register_queue_async("_crawlos_reserved")
        with pytest.raises(CRAWLOSException, match="cannot be called from a workflow"):
            await CRAWLOS.set_latest_application_version_async(CRAWLOS.application_version)
        with pytest.raises(CRAWLOSException, match="Invalid cron schedule"):
            await CRAWLOS.create_schedule_async(
                schedule_name="bad", workflow_fn=target_workflow, schedule="nope"
            )
        await asyncio.gather(
            CRAWLOS.create_schedule_async(
                schedule_name=schedule_name,
                workflow_fn=target_workflow,
                schedule="0 0 1 1 *",
                queue_name=queue_name,
            ),
            CRAWLOS.get_schedule_async(schedule_name),
            CRAWLOS.list_schedules_async(),
            CRAWLOS.delete_schedule_async(f"no-such-schedule-{uuid.uuid4()}"),
            CRAWLOS.register_queue_async(f"durable-q-{uuid.uuid4()}"),
            CRAWLOS.list_queues_async(),
            CRAWLOS.delete_queue_async(f"no-such-queue-{uuid.uuid4()}"),
            CRAWLOS.get_latest_application_version_async(),
            CRAWLOS.list_application_versions_async(),
            CRAWLOS.list_queues_async(),
        )
        await CRAWLOS.delete_schedule_async(schedule_name)
        # A failed queue check is recorded as the step's error.
        try:
            await CRAWLOS.create_schedule_async(
                schedule_name=f"durable-sched-{uuid.uuid4()}",
                workflow_fn=target_workflow,
                schedule="0 0 1 1 *",
                queue_name=f"no-such-queue-{uuid.uuid4()}",
            )
        except CRAWLOSException as e:
            return str(e)
        return "created"

    expected_steps = [
        (1, "CRAWLOS.createSchedule"),
        (2, "CRAWLOS.getSchedule"),
        (3, "CRAWLOS.listSchedules"),
        (4, "CRAWLOS.deleteSchedule"),
        (5, "CRAWLOS.registerQueue"),
        (6, "CRAWLOS.listQueues"),
        (7, "CRAWLOS.deleteQueue"),
        (8, "CRAWLOS.getLatestApplicationVersion"),
        (9, "CRAWLOS.listApplicationVersions"),
        (10, "CRAWLOS.listQueues"),
        (11, "CRAWLOS.deleteSchedule"),
        (12, "CRAWLOS.createSchedule"),
    ]
    handle = await CRAWLOS.start_workflow_async(concurrent_workflow)
    assert "is not declared" in await handle.get_result()
    assert await steps_of_async(handle.workflow_id) == expected_steps
    steps = await CRAWLOS.list_workflow_steps_async(handle.workflow_id)
    assert steps[11]["error"] is not None

    # The queue check is recorded with createSchedule: with the queue deleted, the
    # replay returns the recorded result instead of failing the check.
    await CRAWLOS.delete_queue_async(queue_name)
    forked = await CRAWLOS.fork_workflow_async(handle.workflow_id, 2)
    assert "is not declared" in await forked.get_result()
    assert await steps_of_async(forked.workflow_id) == expected_steps


def test_migrate_refused_in_workflow_body(crawlos: CRAWLOS, tmp_path: Path) -> None:
    # A throwaway database, so the step half does not migrate the test's own.
    database_path = tmp_path / "migrate.sqlite"
    system_database_url = f"sqlite:///{database_path}"

    @CRAWLOS.step()
    def migrate_step() -> None:
        CRAWLOS.migrate(system_database_url)

    @CRAWLOS.workflow()
    def migrate_workflow() -> None:
        CRAWLOS.migrate(system_database_url)

    @CRAWLOS.workflow()
    def migrate_from_step_workflow() -> None:
        migrate_step()

    with pytest.raises(CRAWLOSException, match="CRAWLOS.migrate cannot be called"):
        migrate_workflow()
    assert not database_path.exists()
    # A step is the right place for the side effect.
    migrate_from_step_workflow()
    assert database_path.exists()
