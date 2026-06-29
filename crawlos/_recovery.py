import threading
import time
from typing import TYPE_CHECKING, Any, List

from crawlos._context import UseLogAttributes
from crawlos._utils import GlobalParams

from ._core import WorkflowHandlePolling, execute_workflow_by_id
from ._error import CRAWLOSWorkflowFunctionNotFoundError
from ._sys_db import GetPendingWorkflowsOutput

if TYPE_CHECKING:
    from ._crawlos import CRAWLOS, WorkflowHandle


def _recover_workflow(
    crawlos: "CRAWLOS", workflow: GetPendingWorkflowsOutput
) -> "WorkflowHandle[Any]":
    if workflow.queue_name:
        # Queued workflows are dispatched by the queue, not run directly by recovery: just return the row to the queue.
        crawlos._sys_db.clear_queue_assignment(workflow.workflow_id)
        return WorkflowHandlePolling(workflow.workflow_id, crawlos)
    return execute_workflow_by_id(crawlos, workflow.workflow_id, True, False)


def startup_recovery_thread(
    crawlos: "CRAWLOS", pending_workflows: List[GetPendingWorkflowsOutput]
) -> None:
    """Attempt to recover local pending workflows on startup using a background thread."""
    stop_event = threading.Event()
    crawlos.background_thread_stop_events.append(stop_event)
    while not stop_event.is_set() and len(pending_workflows) > 0:
        for pending_workflow in list(pending_workflows):
            try:
                _recover_workflow(crawlos, pending_workflow)
                pending_workflows.remove(pending_workflow)
            except CRAWLOSWorkflowFunctionNotFoundError as e:
                with UseLogAttributes(workflow_id=pending_workflow.workflow_id):
                    crawlos.logger.warning(
                        f"Exception encountered when recovering workflow {pending_workflow.workflow_id}: {e.message}"
                    )
                time.sleep(1)
            except Exception as e:
                with UseLogAttributes(workflow_id=pending_workflow.workflow_id):
                    crawlos.logger.error(
                        f"Exception encountered when recovering workflow {pending_workflow.workflow_id}:",
                        exc_info=e,
                    )
                pending_workflows.remove(pending_workflow)


def recover_pending_workflows(
    crawlos: "CRAWLOS", executor_ids: List[str] = ["local"]
) -> List["WorkflowHandle[Any]"]:
    """Attempt to recover pending workflows for a list of specific executors and return workflow handles for them."""
    workflow_handles: List["WorkflowHandle[Any]"] = []
    for executor_id in executor_ids:
        pending_workflows = crawlos._sys_db.get_pending_workflows(
            executor_id, GlobalParams.app_version
        )
        for pending_workflow in pending_workflows:
            try:
                handle = _recover_workflow(crawlos, pending_workflow)
                workflow_handles.append(handle)
            except Exception as e:
                with UseLogAttributes(workflow_id=pending_workflow.workflow_id):
                    crawlos.logger.error(
                        f"Exception encountered when recovering workflow {pending_workflow.workflow_id}:",
                        exc_info=e,
                    )
        crawlos.logger.info(
            f"Recovering {len(pending_workflows)} workflows for executor {executor_id} from version {GlobalParams.app_version}"
        )
    return workflow_handles
