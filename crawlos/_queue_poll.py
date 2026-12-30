"""Claim accounting and dispatch for one queue poll across all shard scopes."""

from __future__ import annotations

import random
import sys
import threading
from typing import TYPE_CHECKING, List, Optional

from sqlalchemy.exc import DBAPIError, OperationalError

from ._core import execute_dequeued_workflow
from ._error import CRAWLOSRecoveryError
from ._utils import GlobalParams, generate_uuid

if TYPE_CHECKING:
    from ._crawlos import CRAWLOS
    from ._queue import Queue


class QueuePoll:
    """Share a single load snapshot across the whole poll.

    Claims consume capacity before handoff to an executor. Re-reading the live
    count on each shard would count a newly started claim twice.
    """

    def __init__(
        self, runtime: CRAWLOS, name: str, stop_event: threading.Event
    ) -> None:
        self.runtime = runtime
        self.name = name
        self.stop_event = stop_event
        self._running: Optional[int] = None
        self.claimed = 0
        self.contended = False

    def load(self) -> int:
        if self._running is None:
            self._running = self.runtime._active_workflows_set.count_for_queue(
                self.name
            )
        return self._running + self.claimed

    def remaining(self, q: Queue) -> int:
        """Room left under this worker's queue-wide concurrency limit, given how many of
        its workflows are already running or claimed."""
        running = self.load()
        if (
            q._partition_worker_concurrency is not None
            and q._partition_worker_concurrency <= 0
        ):
            return 0
        if q._worker_concurrency is None:
            return sys.maxsize
        return max(0, q._worker_concurrency - running)

    def _dispatch(self, workflow_ids: List[str], owner_xid: str) -> None:
        """Fetch the claimed workflows' statuses in one round trip, then dispatch each."""
        self.claimed += len(workflow_ids)
        if not workflow_ids:
            return
        crawlos = self.runtime
        try:
            found = {
                status["workflow_uuid"]: status
                for status in crawlos._sys_db.get_workflow_statuses(workflow_ids)
            }
        except Exception as e:
            crawlos.logger.warning(f"Error fetching dequeued workflow statuses: {e}")
            found = {}
        for id in workflow_ids:
            try:
                status = found.get(id) or crawlos._sys_db.get_workflow_status(id)
                if status is None:
                    raise CRAWLOSRecoveryError(id, "Workflow status not found")
                execute_dequeued_workflow(crawlos, status, owner_xid)
            except Exception as e:
                crawlos.logger.error(f"Error executing workflow {id}: {e}")

    def dequeue(self, queue: Queue, is_latest_version: Optional[bool]) -> None:
        """Claim one shard scope, preserving its ownership token on lost replies."""
        crawlos = self.runtime
        stop_event = self.stop_event
        owner_xid: Optional[str] = None
        try:
            if not queue._has_partition_limits():
                owner_xid = generate_uuid()
                dequeued_workflows, _ = crawlos._sys_db.start_queued_workflows(
                    queue,
                    GlobalParams.executor_id,
                    GlobalParams.app_version,
                    None,
                    self.load(),
                    owner_xid=owner_xid,
                    is_latest_version=is_latest_version,
                )
                self._dispatch(dequeued_workflows, owner_xid)
            elif (
                queue._partition_concurrency == 1
                and queue._concurrency is None
                and queue._limiter is None
                and queue._partition_limiter is None
            ):
                # Optimization: Batch dequeue if partition concurrency is 1
                max_tasks = self.remaining(queue)
                if max_tasks > 0:
                    owner_xid = generate_uuid()
                    dequeued_workflows = (
                        crawlos._sys_db.start_queued_partitioned_workflows(
                            queue,
                            GlobalParams.executor_id,
                            GlobalParams.app_version,
                            max_tasks,
                            owner_xid=owner_xid,
                            is_latest_version=is_latest_version,
                        )
                    )
                    self._dispatch(dequeued_workflows, owner_xid)
            else:
                # Room left under the queue-wide limit; each claim still rechecks it in its own transaction.
                global_budget = sys.maxsize
                if queue._concurrency is not None:
                    global_budget = (
                        queue._concurrency
                        - crawlos._sys_db.count_pending_queue_workflows(queue.name)
                    )
                # Iterate through partitions one at a time in random order to prevent starvation.
                partition_keys = (
                    crawlos._sys_db.get_queue_partitions(queue.name)
                    if global_budget > 0
                    else []
                )
                random.shuffle(partition_keys)
                claimed = 0
                for key in partition_keys:
                    if self.remaining(queue) <= 0 or claimed >= global_budget:
                        break
                    owner_xid = generate_uuid()
                    try:
                        dequeued_workflows, stop_reason = (
                            crawlos._sys_db.start_queued_workflows(
                                queue,
                                GlobalParams.executor_id,
                                GlobalParams.app_version,
                                key,
                                self.load(),
                                crawlos._active_workflows_set.count_for_partition(
                                    queue.name, key
                                ),
                                owner_xid=owner_xid,
                                is_latest_version=is_latest_version,
                            )
                        )
                    except DBAPIError as e:
                        # Lock held or claim raced by another worker: skip just this partition, no queue-wide backoff.
                        if crawlos._sys_db.is_lock_conflict(
                            e
                        ) or crawlos._sys_db.is_serialization_conflict(e):
                            continue
                        raise
                    claimed += len(dequeued_workflows)
                    self._dispatch(dequeued_workflows, owner_xid)
                    # A queue-wide limit (e.g. filled by peers since the snapshot) leaves every other partition empty too.
                    if stop_reason in ("concurrency", "limiter"):
                        break
                    # With a queue-wide limit the claim lock spans the queue, so every other partition is held too.
                    if stop_reason == "claim_lock" and (
                        queue._concurrency is not None or queue._limiter is not None
                    ):
                        break
        except DBAPIError as e:
            if crawlos._sys_db.is_lock_conflict(e):
                # Another worker is dequeueing this queue right now; retry next
                # poll without backing off.
                crawlos.logger.debug(
                    f"Queue {queue.name} is locked by another worker; retrying next poll."
                )
            elif crawlos._sys_db.is_serialization_conflict(e):
                # Backed off once per poll below, however many scopes conflicted.
                self.contended = True
            else:
                if isinstance(e, OperationalError) or not stop_event.is_set():
                    # Other database errors stay quiet while stopping, like any other exception.
                    crawlos.logger.warning(
                        f"Exception encountered in queue thread for {queue.name}: {e}"
                    )
                # The claim may have committed with its reply lost: start what its token holds.
                if owner_xid is not None:
                    lost = crawlos._sys_db.get_claimed_workflows(queue.name, owner_xid)
                    self._dispatch(lost, owner_xid)
        except Exception as e:
            if not stop_event.is_set():
                # Only print the error if the thread is not stopping
                crawlos.logger.warning(
                    f"Exception encountered in queue thread for {queue.name}: {e}"
                )
