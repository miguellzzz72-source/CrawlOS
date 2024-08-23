import threading
import traceback
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Callable

if TYPE_CHECKING:
    from crawlos.crawlos import CRAWLOS

from ..context import SetWorkflowUUID
from ..logger import crawlos_logger
from .croniter import croniter  # type: ignore

ScheduledWorkflow = Callable[[datetime, datetime], None]


def scheduler_loop(
    func: ScheduledWorkflow, cron: str, stop_event: threading.Event
) -> None:
    iter = croniter(cron, datetime.now(timezone.utc))
    while not stop_event.is_set():
        nextExecTime = iter.get_next(datetime)
        sleepTime = nextExecTime - datetime.now(timezone.utc)
        if stop_event.wait(timeout=sleepTime.total_seconds()):
            return
        with SetWorkflowUUID(f"sched-{func.__qualname__}-{nextExecTime.isoformat()}"):
            try:
                func(nextExecTime, datetime.now(timezone.utc))
            except Exception as e:
                crawlos_logger.error(
                    f"Exception encountered in scheduled workflow: {traceback.format_exc()}"
                )
                pass  # Let the thread keep running


def scheduled(
    crawlos: "CRAWLOS", cron: str
) -> Callable[[ScheduledWorkflow], ScheduledWorkflow]:
    def decorator(func: ScheduledWorkflow) -> ScheduledWorkflow:
        stop_event = threading.Event()
        crawlos.stop_events.append(stop_event)
        crawlos.executor.submit(scheduler_loop, func, cron, stop_event)
        return func

    return decorator
