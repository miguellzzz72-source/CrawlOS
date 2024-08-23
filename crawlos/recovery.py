import threading
import time
import traceback
from typing import TYPE_CHECKING, List

from crawlos.context import SetWorkflowRecovery
from crawlos.error import CRAWLOSWorkflowFunctionNotFoundError

if TYPE_CHECKING:
    from crawlos.crawlos import CRAWLOS


def startup_recovery_thread(crawlos: "CRAWLOS", workflow_ids: List[str]) -> None:
    """
    A background thread that attempts to recover local pending workflows on startup.
    """
    stop_event = threading.Event()
    crawlos.stop_events.append(stop_event)
    while not stop_event.is_set() and len(workflow_ids) > 0:
        try:
            for workflowID in list(workflow_ids):
                with SetWorkflowRecovery():
                    crawlos.execute_workflow_uuid(workflowID)
                workflow_ids.remove(workflowID)
        except CRAWLOSWorkflowFunctionNotFoundError:
            time.sleep(1)
        except Exception as e:
            crawlos.logger.error(
                f"Exception encountered when recovering workflows: {traceback.format_exc()}"
            )
            raise e
