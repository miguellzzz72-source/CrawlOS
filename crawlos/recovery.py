import os
import threading
import time
import traceback
from typing import TYPE_CHECKING, Any, List

from crawlos.context import SetWorkflowRecovery
from crawlos.core import _execute_workflow_uuid
from crawlos.error import CRAWLOSWorkflowFunctionNotFoundError

if TYPE_CHECKING:
    from crawlos.crawlos import CRAWLOS, WorkflowHandle


def _startup_recovery_thread(crawlos: "CRAWLOS", workflow_ids: List[str]) -> None:
    """
    A background thread that attempts to recover local pending workflows on startup.
    """
    stop_event = threading.Event()
    crawlos.stop_events.append(stop_event)
    while not stop_event.is_set() and len(workflow_ids) > 0:
        try:
            for workflowID in list(workflow_ids):
                with SetWorkflowRecovery():
                    _execute_workflow_uuid(crawlos, workflowID)
                workflow_ids.remove(workflowID)
        except CRAWLOSWorkflowFunctionNotFoundError:
            time.sleep(1)
        except Exception as e:
            crawlos.logger.error(
                f"Exception encountered when recovering workflows: {traceback.format_exc()}"
            )
            raise e


def _recover_pending_workflows(
    crawlos: "CRAWLOS", executor_ids: List[str] = ["local"]
) -> List["WorkflowHandle[Any]"]:
    workflow_handles: List["WorkflowHandle[Any]"] = []
    for executor_id in executor_ids:
        if executor_id == "local" and os.environ.get("CRAWLOS__VMID"):
            crawlos.logger.debug(
                f"Skip local recovery because it's running in a VM: {os.environ.get('CRAWLOS__VMID')}"
            )
        crawlos.logger.debug(f"Recovering pending workflows for executor: {executor_id}")
        workflow_ids = crawlos.sys_db.get_pending_workflows(executor_id)
        crawlos.logger.debug(f"Pending workflows: {workflow_ids}")

        for workflowID in workflow_ids:
            with SetWorkflowRecovery():
                handle = _execute_workflow_uuid(crawlos, workflowID)
            workflow_handles.append(handle)

    crawlos.logger.info("Recovered pending workflows")
    return workflow_handles
