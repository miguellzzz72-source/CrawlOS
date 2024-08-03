import os
from concurrent.futures import Future
from typing import Generic, TypeVar, cast

from crawlos.communicator import CommunicatorContext
from crawlos.context import CRAWLOSContext
from crawlos.transaction import TransactionContext

R = TypeVar("R")


class WorkflowContext(CRAWLOSContext):

    def __init__(self, workflow_uuid: str):
        self.workflow_uuid = workflow_uuid
        self.function_id = 0
        super().__init__()

    def txn_ctx(self) -> TransactionContext:
        return cast(TransactionContext, self)

    def comm_ctx(self) -> CommunicatorContext:
        return cast(CommunicatorContext, self)


class WorkflowHandle(Generic[R]):

    def __init__(self, workflow_uuid: str, future: Future[R]):
        self.workflow_uuid = workflow_uuid
        self.future = future

    def get_workflow_uuid(self) -> str:
        return self.workflow_uuid

    def get_result(self) -> R:
        return self.future.result()
