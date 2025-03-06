import os
import threading
import time
import traceback
from typing import TYPE_CHECKING, Any, List

from crawlos._utils import GlobalParams

from ._core import execute_workflow_by_id
from ._error import CRAWLOSWorkflowFunctionNotFoundError
from ._sys_db import GetPendingWorkflowsOutput

if TYPE_CHECKING:
    from ._crawlos import CRAWLOS, WorkflowHandle


def startup_recovery_thread(
    crawlos: "CRAWLOS", pending_workflows: List[GetPendingWorkflowsOutput]
) -> None:
    """Attempt to recover local pending workflows on startup using a background thread."""
    stop_event = threading.Event()
    crawlos.stop_events.append(stop_event)
    while not stop_event.is_set() and len(pending_workflows) > 0:
        try:
            for pending_workflow in list(pending_workflows):
                if (
                    pending_workflow.queue_name
                    and pending_workflow.queue_name != "_crawlos_internal_queue"
                ):
                    cleared = crawlos._sys_db.clear_queue_assignment(pending_workflow.workflow_uuid)
                    if cleared:
                        continue
                execute_workflow_by_id(crawlos, pending_workflow.workflow_uuid)
                pending_workflows.remove(pending_workflow)
        except CRAWLOSWorkflowFunctionNotFoundError:
            time.sleep(1)
        except Exception as e:
            crawlos.logger.error(
                f"Exception encountered when recovering workflows: {traceback.format_exc()}"
            )
            raise e


def recover_pending_workflows(
    crawlos: "CRAWLOS", executor_ids: List[str] = ["local"]
) -> List["WorkflowHandle[Any]"]:
    """Attempt to recover pending workflows for a list of specific executors and return workflow handles for them."""
    workflow_handles: List["WorkflowHandle[Any]"] = []
    for executor_id in executor_ids:
        crawlos.logger.debug(f"Recovering pending workflows for executor: {executor_id}")
        pending_workflows = crawlos._sys_db.get_pending_workflows(
            executor_id, GlobalParams.app_version
        )
        for pending_workflow in pending_workflows:
            if (
                pending_workflow.queue_name
                and pending_workflow.queue_name != "_crawlos_internal_queue"
            ):
                try:
                    cleared = crawlos._sys_db.clear_queue_assignment(pending_workflow.workflow_uuid)
                    if cleared:
                        workflow_handles.append(
                            crawlos.retrieve_workflow(pending_workflow.workflow_uuid)
                        )
                    else:
                        workflow_handles.append(
                            execute_workflow_by_id(crawlos, pending_workflow.workflow_uuid)
                        )
                except Exception as e:
                    crawlos.logger.error(e)
            else:
                workflow_handles.append(
                    execute_workflow_by_id(crawlos, pending_workflow.workflow_uuid)
                )
        crawlos.logger.info(
            f"Recovering {len(pending_workflows)} workflows from version {GlobalParams.app_version}"
        )
    return workflow_handles
