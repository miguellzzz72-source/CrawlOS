from __future__ import annotations

import os
import uuid
from contextvars import ContextVar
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


##############################################################
##### Low-level context management (using contextvars)
##############################################################


crawlos_context_var: ContextVar[Optional[CRAWLOSContext]] = ContextVar(
    "crawlos_context", default=None
)


def setLocalCRAWLOSContext(ctx: Optional[CRAWLOSContext]) -> None:
    crawlos_context_var.set(ctx)


def clearLocalCRAWLOSContext() -> None:
    crawlos_context_var.set(None)


def getLocalCRAWLOSContext() -> Optional[CRAWLOSContext]:
    return crawlos_context_var.get()


def assertCurrentCRAWLOSContext() -> CRAWLOSContext:
    rv = getLocalCRAWLOSContext()
    assert rv
    return rv


##############################################################
##### High-level context management  (using contextlib)
##############################################################


class CRAWLOSContextEnsure:
    def __init__(self) -> None:
        self.createdCtx = False

    def __enter__(self) -> CRAWLOSContextEnsure:
        # Code to create a basic context
        ctx = getLocalCRAWLOSContext()
        if ctx is None:
            self.createdCtx = True
            setLocalCRAWLOSContext(CRAWLOSContext())
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> Literal[False]:
        # Code to clean up the basic context if we created it
        if self.createdCtx:
            clearLocalCRAWLOSContext()
        return False  # Did not handle


class CRAWLOSContextSwap:
    def __init__(self, ctx: CRAWLOSContext) -> None:
        self.next_ctx = ctx
        self.prev_ctx: Optional[CRAWLOSContext] = None

    def __enter__(self) -> CRAWLOSContextSwap:
        self.prev_ctx = getLocalCRAWLOSContext()
        setLocalCRAWLOSContext(self.next_ctx)
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> Literal[False]:
        assert getLocalCRAWLOSContext() == self.next_ctx
        setLocalCRAWLOSContext(self.prev_ctx)
        return False  # Did not handle


# Set next WFID
class SetWorkflowUUID:
    def __init__(self, wfid: str) -> None:
        self.createdCtx = False
        self.wfid = wfid

    def __enter__(self) -> SetWorkflowUUID:
        # Code to create a basic context
        ctx = getLocalCRAWLOSContext()
        if ctx is None:
            self.createdCtx = True
            setLocalCRAWLOSContext(CRAWLOSContext())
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
            clearLocalCRAWLOSContext()
        return False  # Did not handle


class EnterCRAWLOSWorkflow:
    def __init__(self) -> None:
        self.createdCtx = False

    def __enter__(self) -> CRAWLOSContext:
        # Code to create a basic context
        ctx = getLocalCRAWLOSContext()
        if ctx is None:
            self.createdCtx = True
            ctx = CRAWLOSContext()
            setLocalCRAWLOSContext(ctx)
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
            clearLocalCRAWLOSContext()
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
