import threading
from concurrent.futures import ThreadPoolExecutor
from random import Random
from typing import Optional

from crawlos._active_workflows import ActiveWorkflowById, ActiveWorkflowEntry
from crawlos._runtime_threads import RuntimeThreads


def test_index_matches_live_executions_under_replay() -> None:
    active = ActiveWorkflowById()
    live: list[tuple[str, Optional[str], Optional[str], ActiveWorkflowEntry]] = []
    rng = Random(17)
    for _ in range(500):
        if live and rng.random() < 0.45:
            entry = live.pop(rng.randrange(len(live)))[3]
            entry.release()
            entry.release()
        else:
            key = str(rng.randrange(9))
            queue = rng.choice([None, "a", "b"])
            partition = rng.choice([None, "x", "y"])
            live.append((key, queue, partition, active.add(key, queue, partition)))
        assert set(active.activeList()) == {row[0] for row in live}
        for name in ("a", "b"):
            assert active.count_for_queue(name) == sum(row[1] == name for row in live)
            for part in (None, "x", "y"):
                assert active.count_for_partition(name, part) == sum(
                    row[1:3] == (name, part) for row in live
                )


def test_concurrent_releases_notify_idle_once() -> None:
    active = ActiveWorkflowById()
    idle: list[str] = []

    def record_idle(key: str) -> None:
        assert not active.is_active(key)
        idle.append(key)

    active.on_idle = record_idle
    entries = [active.add("shared", "jobs", "east") for _ in range(50)]
    with ThreadPoolExecutor(max_workers=8) as executor:
        list(executor.map(lambda entry: entry.release(), entries * 4))
    assert idle == ["shared"]
    assert active.count_for_queue("jobs") == 0
    assert active.count_for_partition("jobs", "east") == 0


def test_thread_group_rejects_late_intake_and_joins_started_threads() -> None:
    group = RuntimeThreads()
    stop = threading.Event()
    group.start(stop.wait, stop=stop)
    group.stop_intake()
    late = threading.Event()
    started = threading.Event()
    group.start(started.set, stop=late)
    group.join()
    assert stop.is_set() and late.is_set()
    assert not started.is_set()
    assert len(group.threads) == 1
    assert not group.threads[0].is_alive()


def test_registration_snapshots_limits_before_async_handoff() -> None:
    from crawlos._queue_registration import QueueRateLimit, QueueRegistration

    queue_limit: QueueRateLimit = {"limit": 10, "period": 1.0}
    partition_limit: QueueRateLimit = {"limit": 2, "period": 0.5}
    registration = QueueRegistration(
        name="jobs",
        concurrency=5,
        global_concurrency=None,
        worker_concurrency=3,
        partition_concurrency=2,
        partition_worker_concurrency=1,
        polling_interval_sec=0.5,
        limiter=queue_limit,
        partition_limiter=partition_limit,
    )
    queue_limit["limit"] = 99
    partition_limit["period"] = 60.0
    assert registration.global_concurrency == 5
    assert registration.limiter == {"limit": 10, "period": 1.0}
    assert registration.partition_limiter == {"limit": 2, "period": 0.5}
