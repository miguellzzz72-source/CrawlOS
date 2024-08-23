from concurrent.futures import Future
from typing import TYPE_CHECKING, TypeVar

from crawlos.error import CRAWLOSNonExistentWorkflowError
from crawlos.workflow import WorkflowHandle, WorkflowStatus

if TYPE_CHECKING:
    from crawlos.crawlos import CRAWLOS

R = TypeVar("R", covariant=True)  # A generic type for workflow return values


class _WorkflowHandleFuture(WorkflowHandle[R]):

    def __init__(self, workflow_uuid: str, future: Future[R], crawlos: "CRAWLOS"):
        super().__init__(workflow_uuid)
        self.future = future
        self.crawlos = crawlos

    def get_result(self) -> R:
        return self.future.result()

    def get_status(self) -> WorkflowStatus:
        stat = self.crawlos.get_workflow_status(self.workflow_uuid)
        if stat is None:
            raise CRAWLOSNonExistentWorkflowError(self.workflow_uuid)
        return stat


class _WorkflowHandlePolling(WorkflowHandle[R]):

    def __init__(self, workflow_uuid: str, crawlos: "CRAWLOS"):
        super().__init__(workflow_uuid)
        self.crawlos = crawlos

    def get_result(self) -> R:
        res: R = self.crawlos.sys_db.await_workflow_result(self.workflow_uuid)
        return res

    def get_status(self) -> WorkflowStatus:
        stat = self.crawlos.get_workflow_status(self.workflow_uuid)
        if stat is None:
            raise CRAWLOSNonExistentWorkflowError(self.workflow_uuid)
        return stat
