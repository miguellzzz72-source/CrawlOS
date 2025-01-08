import threading
import traceback
from typing import TYPE_CHECKING, Optional, TypedDict

from ._core import P, R, execute_workflow_by_id, start_workflow

if TYPE_CHECKING:
    from ._crawlos import CRAWLOS, Workflow, WorkflowHandle


class QueueRateLimit(TypedDict):
    """
    Limit the maximum number of workflows from this queue that can be started in a given period.

    If the limit is 5 and the period is 10, no more than 5 functions can be
    started per 10 seconds.
    """

    limit: int
    period: float


class Queue:
    """
    Workflow queue.

    Workflow queues allow workflows to be started at a later time, based on concurrency and
    rate limits.
    """

    def __init__(
        self,
        name: str,
        concurrency: Optional[int] = None,
        limiter: Optional[QueueRateLimit] = None,
    ) -> None:
        self.name = name
        self.concurrency = concurrency
        self.limiter = limiter
        from ._crawlos import _get_or_create_crawlos_registry

        registry = _get_or_create_crawlos_registry()
        registry.queue_info_map[self.name] = self

    def enqueue(
        self, func: "Workflow[P, R]", *args: P.args, **kwargs: P.kwargs
    ) -> "WorkflowHandle[R]":
        from ._crawlos import _get_crawlos_instance

        crawlos = _get_crawlos_instance()
        return start_workflow(crawlos, func, self.name, False, *args, **kwargs)


def queue_thread(stop_event: threading.Event, crawlos: "CRAWLOS") -> None:
    while not stop_event.is_set():
        if stop_event.wait(timeout=1):
            return
        for _, queue in crawlos._registry.queue_info_map.items():
            try:
                wf_ids = crawlos._sys_db.start_queued_workflows(queue, crawlos._executor_id)
                for id in wf_ids:
                    execute_workflow_by_id(crawlos, id)
            except Exception:
                crawlos.logger.warning(
                    f"Exception encountered in queue thread: {traceback.format_exc()}"
                )
