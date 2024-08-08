from __future__ import annotations

import os
import threading
import uuid
from types import TracebackType
from typing import Literal, Optional, Type

from sqlalchemy.orm import Session

from .logger import crawlos_logger


class CRAWLOSContext:
    def __init__(self) -> None:
        self.executor_id = os.environ.get("CRAWLOS__VMID", "local")
        self.app_version = os.environ.get("CRAWLOS__APPVERSION", "")
        self.app_id = os.environ.get("CRAWLOS__APPID", "")

        self.logger = crawlos_logger

        self.id_assigned_for_next_workflow: str = ""

        self.workflow_uuid: str = ""
        self.function_id: int = -1

        self.curr_comm_function_id: int = -1
        self.curr_tx_function_id: int = -1
        self.sql_session: Optional[Session] = None

    def create_child(self) -> CRAWLOSContext:
        rv = CRAWLOSContext()
        rv.logger = self.logger
        rv.id_assigned_for_next_workflow = self.id_assigned_for_next_workflow
        self.id_assigned_for_next_workflow = ""
        return rv

    def assign_workflow_id(self) -> str:
        if len(self.id_assigned_for_next_workflow) > 0:
            wfid = self.id_assigned_for_next_workflow
        else:
            wfid = str(uuid.uuid4())
        return wfid

    def start_workflow(self, wfid: Optional[str]) -> None:
        if wfid is None or len(wfid) == 0:
            wfid = self.assign_workflow_id()
            self.id_assigned_for_next_workflow = ""
        self.workflow_uuid = wfid
        self.function_id = 0

    def end_workflow(self) -> None:
        self.workflow_uuid = ""
        self.function_id = -1

    def is_in_workflow(self) -> bool:
        return len(self.workflow_uuid) > 0

    def is_workflow(self) -> bool:
        return (
            len(self.workflow_uuid) > 0
            and not self.is_communicator()
            and not self.is_transaction()
        )

    def is_transaction(self) -> bool:
        return self.sql_session is not None

    def is_communicator(self) -> bool:
        return self.curr_comm_function_id >= 0

    def start_communicator(self, fid: int) -> None:
        self.curr_comm_function_id = fid

    def end_communicator(self) -> None:
        self.curr_comm_function_id = -1

    def start_transaction(self, ses: Session, fid: int) -> None:
        self.sql_session = ses
        self.curr_tx_function_id = fid

    def end_transaction(self) -> None:
        self.sql_session = None
        self.curr_tx_function_id = -1


# The tss code (for synchronous programming model)
class CRAWLOSThreadLocal(threading.local):
    def __init__(self) -> None:
        self.crawlos_ctx: Optional[CRAWLOSContext] = None


# Create a thread-local storage object
crawlos_thread_local_data = CRAWLOSThreadLocal()


def setThreadLocalCRAWLOSContext(ctx: Optional[CRAWLOSContext]) -> None:
    crawlos_thread_local_data.crawlos_ctx = ctx


def clearThreadLocalCRAWLOSContext() -> None:
    crawlos_thread_local_data.crawlos_ctx = None


def getThreadLocalCRAWLOSContext() -> Optional[CRAWLOSContext]:
    return crawlos_thread_local_data.crawlos_ctx


def assertCurrentCRAWLOSContext() -> CRAWLOSContext:
    rv = getThreadLocalCRAWLOSContext()
    assert rv
    return rv


class CRAWLOSContextEnsure:
    def __init__(self) -> None:
        self.createdCtx = False

    def __enter__(self) -> CRAWLOSContextEnsure:
        # Code to create a basic context
        ctx = getThreadLocalCRAWLOSContext()
        if ctx is None:
            self.createdCtx = True
            setThreadLocalCRAWLOSContext(CRAWLOSContext())
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> Literal[False]:
        # Code to clean up the basic context if we created it
        if self.createdCtx:
            clearThreadLocalCRAWLOSContext()
        return False  # Did not handle


class CRAWLOSContextSwap:
    def __init__(self, ctx: CRAWLOSContext) -> None:
        self.next_ctx = ctx
        self.prev_ctx: Optional[CRAWLOSContext] = None

    def __enter__(self) -> CRAWLOSContextSwap:
        self.prev_ctx = getThreadLocalCRAWLOSContext()
        setThreadLocalCRAWLOSContext(self.next_ctx)
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> Literal[False]:
        assert getThreadLocalCRAWLOSContext() == self.next_ctx
        setThreadLocalCRAWLOSContext(self.prev_ctx)
        return False  # Did not handle


# Set next WFID
class SetWorkflowUUID:
    def __init__(self, wfid: str) -> None:
        self.createdCtx = False
        self.wfid = wfid

    def __enter__(self) -> SetWorkflowUUID:
        # Code to create a basic context
        ctx = getThreadLocalCRAWLOSContext()
        if ctx is None:
            self.createdCtx = True
            setThreadLocalCRAWLOSContext(CRAWLOSContext())
        assertCurrentCRAWLOSContext().id_assigned_for_next_workflow = self.wfid
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> Literal[False]:
        # Code to clean up the basic context if we created it
        if self.createdCtx:
            clearThreadLocalCRAWLOSContext()
        return False  # Did not handle


class EnterCRAWLOSWorkflow:
    def __init__(self) -> None:
        self.createdCtx = False

    def __enter__(self) -> CRAWLOSContext:
        # Code to create a basic context
        ctx = getThreadLocalCRAWLOSContext()
        if ctx is None:
            self.createdCtx = True
            ctx = CRAWLOSContext()
            setThreadLocalCRAWLOSContext(ctx)
        assert not ctx.is_in_workflow()
        ctx.start_workflow(None)  # Will get from the context's next wf uuid
        return ctx

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> Literal[False]:
        assert assertCurrentCRAWLOSContext().is_in_workflow()
        assertCurrentCRAWLOSContext().end_workflow()
        # Code to clean up the basic context if we created it
        if self.createdCtx:
            clearThreadLocalCRAWLOSContext()
        return False  # Did not handle


class EnterCRAWLOSCommunicator:
    def __init__(self) -> None:
        pass

    def __enter__(self) -> CRAWLOSContext:
        ctx = assertCurrentCRAWLOSContext()
        assert ctx.is_workflow()
        ctx.function_id += 1
        ctx.start_communicator(ctx.function_id)
        return ctx

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> Literal[False]:
        ctx = assertCurrentCRAWLOSContext()
        assert ctx.is_communicator()
        ctx.end_communicator()
        return False  # Did not handle


class EnterCRAWLOSTransaction:
    def __init__(self, sqls: Session) -> None:
        self.sqls = sqls

    def __enter__(self) -> CRAWLOSContext:
        ctx = assertCurrentCRAWLOSContext()
        assert ctx.is_workflow()
        ctx.function_id += 1
        ctx.start_transaction(self.sqls, ctx.function_id)
        return ctx

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> Literal[False]:
        ctx = assertCurrentCRAWLOSContext()
        assert ctx.is_transaction()
        ctx.end_transaction()
        return False  # Did not handle


# TODO Enter Child WF
