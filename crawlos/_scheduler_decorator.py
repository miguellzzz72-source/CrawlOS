import random
import threading
import traceback
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Callable, Coroutine

from ._logger import crawlos_logger

if TYPE_CHECKING:
    from ._crawlos import CRAWLOSRegistry

from ._context import SetEnqueueOptions, SetWorkflowID
from ._croniter import croniter  # type: ignore
from ._registrations import get_crawlos_func_name

DecoratedScheduledWorkflow = (
    Callable[[datetime, datetime], None]
    | Callable[[datetime, datetime], Coroutine[Any, Any, None]]
)


def decorator_scheduler_loop(
    func: DecoratedScheduledWorkflow, cron: str, stop_event: threading.Event
) -> None:
    from crawlos._crawlos import _get_crawlos_instance

    crawlos = _get_crawlos_instance()
    scheduler_queue = crawlos._registry.get_internal_queue()
    try:
        iter = croniter(cron, datetime.now(timezone.utc), second_at_beginning=True)
    except Exception:
        crawlos_logger.error(
            f'Cannot run scheduled function {get_crawlos_func_name(func)}. Invalid crontab "{cron}"'
        )
        raise
    while not stop_event.is_set():
        next_exec_time = iter.get_next(datetime)
        sleep_time = (next_exec_time - datetime.now(timezone.utc)).total_seconds()
        sleep_time = max(0, sleep_time)
        # To prevent a "thundering herd" problem in a distributed setting,
        # apply jitter of up to 10% the sleep time, capped at 10 seconds
        max_jitter = min(sleep_time / 10, 10)
        jitter = random.uniform(0, max_jitter)
        if stop_event.wait(timeout=sleep_time + jitter):
            return
        try:
            workflowID = (
                f"sched-{get_crawlos_func_name(func)}-{next_exec_time.isoformat()}"
            )
            if not crawlos._sys_db.get_workflow_status(workflowID):
                latest_application_version = (
                    crawlos._sys_db.get_latest_application_version()["version_name"]
                )
                with (
                    SetWorkflowID(workflowID),
                    SetEnqueueOptions(app_version=latest_application_version),
                ):
                    scheduler_queue.enqueue(
                        func, next_exec_time, datetime.now(timezone.utc)
                    )
        except Exception:
            crawlos_logger.warning(
                f"Exception encountered in scheduler thread: {traceback.format_exc()})"
            )


def scheduled(
    crawlosreg: "CRAWLOSRegistry", cron: str
) -> Callable[[DecoratedScheduledWorkflow], DecoratedScheduledWorkflow]:
    def decorator(func: DecoratedScheduledWorkflow) -> DecoratedScheduledWorkflow:
        try:
            croniter(cron, datetime.now(timezone.utc), second_at_beginning=True)
        except Exception:
            raise ValueError(
                f'Invalid crontab "{cron}" for scheduled function function {get_crawlos_func_name(func)}.'
            )
        stop_event = threading.Event()
        crawlosreg.register_poller(
            stop_event, decorator_scheduler_loop, func, cron, stop_event
        )
        return func

    return decorator
