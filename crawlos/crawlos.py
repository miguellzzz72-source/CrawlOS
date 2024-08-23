from __future__ import annotations

import os
import sys
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from functools import wraps
from logging import Logger
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    List,
    Literal,
    Optional,
    Protocol,
    Tuple,
    Type,
    TypeVar,
    cast,
)

from opentelemetry.trace import Span

from crawlos.core import _WorkflowHandleFuture, _WorkflowHandlePolling
from crawlos.decorators import classproperty
from crawlos.recovery import startup_recovery_thread
from crawlos.registrations import (
    CRAWLOSClassInfo,
    get_config_name,
    get_crawlos_class_name,
    get_crawlos_func_name,
    get_func_info,
    get_or_create_class_info,
    get_or_create_func_info,
    set_crawlos_func_name,
)
from crawlos.roles import check_required_roles, default_required_roles, required_roles
from crawlos.scheduler.scheduler import ScheduledWorkflow, scheduled

from .tracer import crawlos_tracer

if TYPE_CHECKING:
    from fastapi import FastAPI
    from .fastapi import Request

from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session

if sys.version_info < (3, 10):
    from typing_extensions import ParamSpec, TypeAlias
else:
    from typing import ParamSpec, TypeAlias

import crawlos.utils as utils
from crawlos.admin_sever import AdminServer
from crawlos.context import (
    CRAWLOSAssumeRole,
    CRAWLOSContext,
    CRAWLOSContextEnsure,
    CRAWLOSContextSwap,
    EnterCRAWLOSChildWorkflow,
    EnterCRAWLOSCommunicator,
    EnterCRAWLOSTransaction,
    EnterCRAWLOSWorkflow,
    OperationType,
    SetWorkflowRecovery,
    SetWorkflowUUID,
    TracedAttributes,
    assert_current_crawlos_context,
    get_local_crawlos_context,
)
from crawlos.error import (
    CRAWLOSCommunicatorMaxRetriesExceededError,
    CRAWLOSException,
    CRAWLOSNonExistentWorkflowError,
    CRAWLOSRecoveryError,
    CRAWLOSWorkflowConflictUUIDError,
    CRAWLOSWorkflowFunctionNotFoundError,
)
from crawlos.workflow import WorkflowHandle, WorkflowStatus

from .application_database import ApplicationDatabase, TransactionResultInternal
from .crawlos_config import ConfigFile, load_config
from .logger import config_logger, crawlos_logger
from .system_database import (
    GetEventWorkflowContext,
    OperationResultInternal,
    SystemDatabase,
    WorkflowInputs,
    WorkflowStatusInternal,
)

# Most CRAWLOS functions are just any callable F, so decorators / wrappers work on F
# There are cases where the parameters P and return value R should be separate
#   Such as for start_workflow, which will return WorkflowHandle[R]
#   In those cases, use something like Workflow[P,R]
F = TypeVar("F", bound=Callable[..., Any])

P = ParamSpec("P")  # A generic type for workflow parameters
R = TypeVar("R", covariant=True)  # A generic type for workflow return values


class CRAWLOSCallProtocol(Protocol[P, R]):
    __name__: str
    __qualname__: str

    def __call__(*args: P.args, **kwargs: P.kwargs) -> R: ...


Workflow: TypeAlias = CRAWLOSCallProtocol[P, R]

TEMP_SEND_WF_NAME = "<temp>.temp_send_workflow"


IsolationLevel = Literal[
    "SERIALIZABLE",
    "REPEATABLE READ",
    "READ COMMITTED",
]


class CRAWLOS:
    def __init__(
        self, fastapi: Optional["FastAPI"] = None, config: Optional[ConfigFile] = None
    ) -> None:
        if config is None:
            config = load_config()
        config_logger(config)
        crawlos_tracer.config(config)
        crawlos_logger.info("Initializing CRAWLOS")
        self.config = config
        self.sys_db = SystemDatabase(config)
        self.app_db = ApplicationDatabase(config)
        self.workflow_info_map: dict[str, Workflow[..., Any]] = {}
        self.class_info_map: dict[str, type] = {}
        self.instance_info_map: dict[str, object] = {}
        self.executor = ThreadPoolExecutor(max_workers=64)
        self.admin_server = AdminServer(crawlos=self)
        self.stop_events: List[threading.Event] = []
        if fastapi is not None:
            from crawlos.fastapi import setup_fastapi_middleware

            setup_fastapi_middleware(fastapi)
        if not os.environ.get("CRAWLOS__VMID"):
            workflow_ids = self.sys_db.get_pending_workflows("local")
            self.executor.submit(startup_recovery_thread, self, workflow_ids)

        # Listen to notifications
        self.executor.submit(self.sys_db._notification_listener)

        # Register send_stub as a workflow
        def send_temp_workflow(
            destination_uuid: str, message: Any, topic: Optional[str]
        ) -> None:
            self.send(destination_uuid, message, topic)

        temp_send_wf = self._workflow_wrapper(send_temp_workflow)
        set_crawlos_func_name(send_temp_workflow, TEMP_SEND_WF_NAME)
        self._register_wf_function(TEMP_SEND_WF_NAME, temp_send_wf)
        crawlos_logger.info("CRAWLOS initialized")
        for handler in crawlos_logger.handlers:
            handler.flush()

    def destroy(self) -> None:
        for event in self.stop_events:
            event.set()
        self.sys_db.destroy()
        self.app_db.destroy()
        self.admin_server.stop()
        self.executor.shutdown(cancel_futures=True)

    def _workflow_wrapper(self, func: F) -> F:
        func.__orig_func = func  # type: ignore

        fi = get_or_create_func_info(func)

        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            rr: Optional[str] = check_required_roles(func, fi)
            attributes: TracedAttributes = {
                "name": func.__name__,
                "operationType": OperationType.WORKFLOW.value,
            }
            inputs: WorkflowInputs = {
                "args": args,
                "kwargs": kwargs,
            }
            ctx = get_local_crawlos_context()
            if ctx and ctx.is_workflow():
                with EnterCRAWLOSChildWorkflow(attributes), CRAWLOSAssumeRole(rr):
                    ctx = assert_current_crawlos_context()  # Now the child ctx
                    status = self._init_workflow(
                        ctx,
                        inputs=inputs,
                        wf_name=get_crawlos_func_name(func),
                        class_name=get_crawlos_class_name(fi, func, args),
                        config_name=get_config_name(fi, func, args),
                    )

                    return self._execute_workflow(status, func, *args, **kwargs)
            else:
                with EnterCRAWLOSWorkflow(attributes), CRAWLOSAssumeRole(rr):
                    ctx = assert_current_crawlos_context()
                    status = self._init_workflow(
                        ctx,
                        inputs=inputs,
                        wf_name=get_crawlos_func_name(func),
                        class_name=get_crawlos_class_name(fi, func, args),
                        config_name=get_config_name(fi, func, args),
                    )

                    return self._execute_workflow(status, func, *args, **kwargs)

        wrapped_func = cast(F, wrapper)
        return wrapped_func

    def _register_wf_function(self, name: str, wrapped_func: F) -> None:
        self.workflow_info_map[name] = wrapped_func

    def _workflow_decorator(self, func: F) -> F:
        wrapped_func = self._workflow_wrapper(func)
        self._register_wf_function(func.__qualname__, wrapped_func)
        return wrapped_func

    def workflow(self) -> Callable[[F], F]:
        return self._workflow_decorator

    def start_workflow(
        self,
        func: Workflow[P, R],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> WorkflowHandle[R]:
        fself: Optional[object] = None
        if hasattr(func, "__self__"):
            fself = func.__self__

        fi = get_func_info(func)
        if fi is None:
            raise CRAWLOSWorkflowFunctionNotFoundError(
                "<NONE>", f"start_workflow: function {func.__name__} is not registered"
            )

        func = cast(Workflow[P, R], func.__orig_func)  # type: ignore

        inputs: WorkflowInputs = {
            "args": args,
            "kwargs": kwargs,
        }

        # Sequence of events for starting a workflow:
        #   First - is there a WF already running?
        #      (and not in tx/comm as that is an error)
        #   Assign an ID to the workflow, if it doesn't have an app-assigned one
        #      If this is a root workflow, assign a new UUID
        #      If this is a child workflow, assign parent wf id with call# suffix
        #   Make a (system) DB record for the workflow
        #   Pass the new context to a worker thread that will run the wf function
        cur_ctx = get_local_crawlos_context()
        if cur_ctx is not None and cur_ctx.is_within_workflow():
            assert cur_ctx.is_workflow()  # Not in tx / comm
            cur_ctx.function_id += 1
            if len(cur_ctx.id_assigned_for_next_workflow) == 0:
                cur_ctx.id_assigned_for_next_workflow = (
                    cur_ctx.workflow_uuid + "-" + str(cur_ctx.function_id)
                )

        new_wf_ctx = CRAWLOSContext() if cur_ctx is None else cur_ctx.create_child()
        new_wf_ctx.id_assigned_for_next_workflow = new_wf_ctx.assign_workflow_id()
        new_wf_uuid = new_wf_ctx.id_assigned_for_next_workflow

        gin_args: Tuple[Any, ...] = args
        if fself is not None:
            gin_args = (fself,)

        status = self._init_workflow(
            new_wf_ctx,
            inputs=inputs,
            wf_name=get_crawlos_func_name(func),
            class_name=get_crawlos_class_name(fi, func, gin_args),
            config_name=get_config_name(fi, func, gin_args),
        )

        if fself is not None:
            future = self.executor.submit(
                cast(Callable[..., R], self._execute_workflow_wthread),
                status,
                func,
                new_wf_ctx,
                fself,
                *args,
                **kwargs,
            )
        else:
            future = self.executor.submit(
                cast(Callable[..., R], self._execute_workflow_wthread),
                status,
                func,
                new_wf_ctx,
                *args,
                **kwargs,
            )
        return _WorkflowHandleFuture(new_wf_uuid, future, self)

    def retrieve_workflow(
        self, workflow_uuid: str, existing_workflow: bool = True
    ) -> WorkflowHandle[R]:
        if existing_workflow:
            stat = self.get_workflow_status(workflow_uuid)
            if stat is None:
                raise CRAWLOSNonExistentWorkflowError(workflow_uuid)
        return _WorkflowHandlePolling(workflow_uuid, self)

    def get_workflow_status(self, workflow_uuid: str) -> Optional[WorkflowStatus]:
        ctx = get_local_crawlos_context()
        if ctx and ctx.is_within_workflow():
            ctx.function_id += 1
            stat = self.sys_db.get_workflow_status_within_wf(
                workflow_uuid, ctx.workflow_uuid, ctx.function_id
            )
        else:
            stat = self.sys_db.get_workflow_status(workflow_uuid)
        if stat is None:
            return None

        return WorkflowStatus(
            workflow_uuid=workflow_uuid,
            status=stat["status"],
            name=stat["name"],
            recovery_attempts=stat["recovery_attempts"],
            class_name=stat["class_name"],
            config_name=stat["config_name"],
            authenticated_user=None,
            assumed_role=None,
            authenticatedRoles=None,
        )

    def _init_workflow(
        self,
        ctx: CRAWLOSContext,
        inputs: WorkflowInputs,
        wf_name: str,
        class_name: Optional[str],
        config_name: Optional[str],
    ) -> WorkflowStatusInternal:
        wfid = (
            ctx.workflow_uuid
            if len(ctx.workflow_uuid) > 0
            else ctx.id_assigned_for_next_workflow
        )
        status: WorkflowStatusInternal = {
            "workflow_uuid": wfid,
            "status": "PENDING",
            "name": wf_name,
            "class_name": class_name,
            "config_name": config_name,
            "output": None,
            "error": None,
            "app_id": ctx.app_id,
            "app_version": ctx.app_version,
            "executor_id": ctx.executor_id,
            "request": (
                utils.serialize(ctx.request) if ctx.request is not None else None
            ),
            "recovery_attempts": None,
        }
        self.sys_db.update_workflow_status(status, False, ctx.in_recovery)

        # If we have an instance name, the first arg is the instance and do not serialize
        if class_name is not None:
            inputs = {"args": inputs["args"][1:], "kwargs": inputs["kwargs"]}
        self.sys_db.update_workflow_inputs(wfid, utils.serialize(inputs))

        return status

    def _execute_workflow_wthread(
        self,
        status: WorkflowStatusInternal,
        func: Workflow[P, R],
        ctx: CRAWLOSContext,
        *args: Any,
        **kwargs: Any,
    ) -> R:
        attributes: TracedAttributes = {
            "name": func.__name__,
            "operationType": OperationType.WORKFLOW.value,
        }
        with CRAWLOSContextSwap(ctx):
            with EnterCRAWLOSWorkflow(attributes):
                try:
                    return self._execute_workflow(status, func, *args, **kwargs)
                except Exception as e:
                    CRAWLOS.logger.error(
                        f"Exception encountered in asynchronous workflow: {traceback.format_exc()}"
                    )
                    raise e

    def _execute_workflow(
        self,
        status: WorkflowStatusInternal,
        func: Workflow[P, R],
        *args: Any,
        **kwargs: Any,
    ) -> R:
        try:
            output = func(*args, **kwargs)
        except CRAWLOSWorkflowConflictUUIDError:
            # Retrieve the workflow handle and wait for the result.
            wf_handle: WorkflowHandle[R] = self.retrieve_workflow(CRAWLOS.workflow_id)
            output = wf_handle.get_result()
            return output
        except Exception as error:
            status["status"] = "ERROR"
            status["error"] = utils.serialize(error)
            self.sys_db.update_workflow_status(status)
            raise error

        status["status"] = "SUCCESS"
        status["output"] = utils.serialize(output)
        self.sys_db.update_workflow_status(status)
        return output

    def transaction(
        self, isolation_level: IsolationLevel = "SERIALIZABLE"
    ) -> Callable[[F], F]:
        def decorator(func: F) -> F:
            def invoke_tx(*args: Any, **kwargs: Any) -> Any:
                with self.app_db.sessionmaker() as session:
                    attributes: TracedAttributes = {
                        "name": func.__name__,
                        "operationType": OperationType.TRANSACTION.value,
                    }
                    with EnterCRAWLOSTransaction(session, attributes=attributes) as ctx:
                        txn_output: TransactionResultInternal = {
                            "workflow_uuid": ctx.workflow_uuid,
                            "function_id": ctx.function_id,
                            "output": None,
                            "error": None,
                            "txn_snapshot": "",  # TODO: add actual snapshot
                            "executor_id": None,
                            "txn_id": None,
                        }
                        retry_wait_seconds = 0.001
                        backoff_factor = 1.5
                        max_retry_wait_seconds = 2.0
                        while True:
                            has_recorded_error = False
                            try:
                                with session.begin():
                                    # This must be the first statement in the transaction!
                                    session.connection(
                                        execution_options={
                                            "isolation_level": isolation_level
                                        }
                                    )
                                    # Check recorded output for OAOO
                                    recorded_output = (
                                        ApplicationDatabase.check_transaction_execution(
                                            session,
                                            ctx.workflow_uuid,
                                            ctx.function_id,
                                        )
                                    )
                                    if recorded_output:
                                        if recorded_output["error"]:
                                            deserialized_error = utils.deserialize(
                                                recorded_output["error"]
                                            )
                                            has_recorded_error = True
                                            raise deserialized_error
                                        elif recorded_output["output"]:
                                            return utils.deserialize(
                                                recorded_output["output"]
                                            )
                                        else:
                                            raise Exception(
                                                "Output and error are both None"
                                            )
                                    output = func(*args, **kwargs)
                                    txn_output["output"] = utils.serialize(output)
                                    assert (
                                        ctx.sql_session is not None
                                    ), "Cannot find a database connection"
                                    ApplicationDatabase.record_transaction_output(
                                        ctx.sql_session, txn_output
                                    )
                                    break
                            except DBAPIError as dbapi_error:
                                if dbapi_error.orig.pgcode == "40001":  # type: ignore
                                    # Retry on serialization failure
                                    CRAWLOS.span.add_event(
                                        "Transaction Serialization Failure",
                                        {"retry_wait_seconds": retry_wait_seconds},
                                    )
                                    time.sleep(retry_wait_seconds)
                                    retry_wait_seconds = min(
                                        retry_wait_seconds * backoff_factor,
                                        max_retry_wait_seconds,
                                    )
                                    continue
                                raise dbapi_error
                            except Exception as error:
                                # Don't record the error if it was already recorded
                                if not has_recorded_error:
                                    txn_output["error"] = utils.serialize(error)
                                    self.app_db.record_transaction_error(txn_output)
                                raise error
                return output

            fi = get_or_create_func_info(func)

            @wraps(func)
            def wrapper(*args: Any, **kwargs: Any) -> Any:
                rr: Optional[str] = check_required_roles(func, fi)
                # Entering transaction is allowed:
                #  In a workflow (that is not in a transaction / comm already)
                #  Not in a workflow (we will start the single op workflow)
                ctx = get_local_crawlos_context()
                if ctx and ctx.is_within_workflow():
                    assert (
                        ctx.is_workflow()
                    ), "Transactions must be called from within workflows"
                    with CRAWLOSAssumeRole(rr):
                        return invoke_tx(*args, **kwargs)
                else:
                    tempwf = self.workflow_info_map.get("<temp>." + func.__qualname__)
                    assert tempwf
                    return tempwf(*args, **kwargs)

            def temp_wf(*args: Any, **kwargs: Any) -> Any:
                return wrapper(*args, **kwargs)

            wrapped_wf = self._workflow_wrapper(temp_wf)
            set_crawlos_func_name(temp_wf, "<temp>." + func.__qualname__)
            self._register_wf_function(get_crawlos_func_name(temp_wf), wrapped_wf)

            return cast(F, wrapper)

        return decorator

    # Mirror the CommunicatorConfig from TS. However, we disable retries by default.
    def communicator(
        self,
        *,
        retries_allowed: bool = False,
        interval_seconds: float = 1.0,
        max_attempts: int = 3,
        backoff_rate: float = 2.0,
    ) -> Callable[[F], F]:
        def decorator(func: F) -> F:

            def invoke_comm(*args: Any, **kwargs: Any) -> Any:

                attributes: TracedAttributes = {
                    "name": func.__name__,
                    "operationType": OperationType.COMMUNICATOR.value,
                }
                with EnterCRAWLOSCommunicator(attributes) as ctx:
                    comm_output: OperationResultInternal = {
                        "workflow_uuid": ctx.workflow_uuid,
                        "function_id": ctx.function_id,
                        "output": None,
                        "error": None,
                    }
                    recorded_output = self.sys_db.check_operation_execution(
                        ctx.workflow_uuid, ctx.function_id
                    )
                    if recorded_output:
                        if recorded_output["error"] is not None:
                            deserialized_error = utils.deserialize(
                                recorded_output["error"]
                            )
                            raise deserialized_error
                        elif recorded_output["output"] is not None:
                            return utils.deserialize(recorded_output["output"])
                        else:
                            raise Exception("Output and error are both None")
                    output = None
                    error = None
                    local_max_attempts = max_attempts if retries_allowed else 1
                    max_retry_interval_seconds: float = 3600  # 1 Hour
                    local_interval_seconds = interval_seconds
                    for attempt in range(1, local_max_attempts + 1):
                        try:
                            output = func(*args, **kwargs)
                            comm_output["output"] = utils.serialize(output)
                            error = None
                            break
                        except Exception as err:
                            error = err
                            if retries_allowed:
                                crawlos_logger.warning(
                                    f"Communicator being automatically retried. (attempt {attempt} of {local_max_attempts}). {traceback.format_exc()}"
                                )
                                CRAWLOS.span.add_event(
                                    f"Communicator attempt {attempt} failed",
                                    {
                                        "error": str(error),
                                        "retryIntervalSeconds": local_interval_seconds,
                                    },
                                )
                                if attempt == local_max_attempts:
                                    error = CRAWLOSCommunicatorMaxRetriesExceededError()
                                else:
                                    time.sleep(local_interval_seconds)
                                    local_interval_seconds = min(
                                        local_interval_seconds * backoff_rate,
                                        max_retry_interval_seconds,
                                    )

                    comm_output["error"] = (
                        utils.serialize(error) if error is not None else None
                    )
                    self.sys_db.record_operation_result(comm_output)
                    if error is not None:
                        raise error
                    return output

            fi = get_or_create_func_info(func)

            @wraps(func)
            def wrapper(*args: Any, **kwargs: Any) -> Any:
                rr: Optional[str] = check_required_roles(func, fi)
                # Entering communicator is allowed:
                #  In a communicator already, just call the original function directly.
                #  In a workflow (that is not in a transaction / comm already)
                #  Not in a workflow (we will start the single op workflow)
                ctx = get_local_crawlos_context()
                if ctx and ctx.is_communicator():
                    # Call the original function directly
                    return func(*args, **kwargs)
                if ctx and ctx.is_within_workflow():
                    assert (
                        ctx.is_workflow()
                    ), "Communicators must be called from within workflows"
                    with CRAWLOSAssumeRole(rr):
                        return invoke_comm(*args, **kwargs)
                else:
                    tempwf = self.workflow_info_map.get("<temp>." + func.__qualname__)
                    assert tempwf
                    return tempwf(*args, **kwargs)

            def temp_wf(*args: Any, **kwargs: Any) -> Any:
                return wrapper(*args, **kwargs)

            wrapped_wf = self._workflow_wrapper(temp_wf)
            set_crawlos_func_name(temp_wf, "<temp>." + func.__qualname__)
            self._register_wf_function(get_crawlos_func_name(temp_wf), wrapped_wf)

            return cast(F, wrapper)

        return decorator

    def register_instance(self, inst: object) -> None:
        config_name = getattr(inst, "config_name")
        class_name = inst.__class__.__name__
        fn = f"{class_name}/{config_name}"
        if fn in self.instance_info_map:
            if self.instance_info_map[fn] is not inst:
                raise Exception(
                    f"Duplicate instance registration for class '{class_name}' instance '{config_name}'"
                )
        else:
            self.instance_info_map[fn] = inst

    def register_class(self, cls: type, ci: CRAWLOSClassInfo) -> None:
        class_name = cls.__name__
        if class_name in self.class_info_map:
            if self.class_info_map[class_name] is not cls:
                raise Exception(f"Duplicate type registration for class '{class_name}'")
        else:
            self.class_info_map[class_name] = cls

    def crawlos_class(self) -> Callable[[Type[Any]], Type[Any]]:
        def create_class_info(cls: Type[Any]) -> Type[Any]:
            ci = get_or_create_class_info(cls)
            self.register_class(cls, ci)
            return cls

        return create_class_info

    def default_required_roles(
        self, roles: List[str]
    ) -> Callable[[Type[Any]], Type[Any]]:
        return default_required_roles(self, roles)

    def required_roles(self, roles: List[str]) -> Callable[[F], F]:
        return required_roles(roles)

    def scheduled(self, cron: str) -> Callable[[ScheduledWorkflow], ScheduledWorkflow]:
        return scheduled(self, cron)

    def send(
        self, destination_uuid: str, message: Any, topic: Optional[str] = None
    ) -> None:
        def do_send(destination_uuid: str, message: Any, topic: Optional[str]) -> None:
            attributes: TracedAttributes = {
                "name": "send",
            }
            with EnterCRAWLOSCommunicator(attributes) as ctx:
                self.sys_db.send(
                    ctx.workflow_uuid,
                    ctx.curr_comm_function_id,
                    destination_uuid,
                    message,
                    topic,
                )

        ctx = get_local_crawlos_context()
        if ctx and ctx.is_within_workflow():
            assert ctx.is_workflow(), "send() must be called from within a workflow"
            return do_send(destination_uuid, message, topic)
        else:
            wffn = self.workflow_info_map.get(TEMP_SEND_WF_NAME)
            assert wffn
            wffn(destination_uuid, message, topic)

    def recv(self, topic: Optional[str] = None, timeout_seconds: float = 60) -> Any:
        cur_ctx = get_local_crawlos_context()
        if cur_ctx is not None:
            # Must call it within a workflow
            assert cur_ctx.is_workflow(), "recv() must be called from within a workflow"
            attributes: TracedAttributes = {
                "name": "recv",
            }
            with EnterCRAWLOSCommunicator(attributes) as ctx:
                ctx.function_id += 1  # Reserve for the sleep
                timeout_function_id = ctx.function_id
                return self.sys_db.recv(
                    ctx.workflow_uuid,
                    ctx.curr_comm_function_id,
                    timeout_function_id,
                    topic,
                    timeout_seconds,
                )
        else:
            # Cannot call it from outside of a workflow
            raise CRAWLOSException("recv() must be called from within a workflow")

    def sleep(self, seconds: float) -> None:
        attributes: TracedAttributes = {
            "name": "sleep",
        }
        if seconds <= 0:
            return
        with EnterCRAWLOSCommunicator(attributes) as ctx:
            self.sys_db.sleep(ctx.workflow_uuid, ctx.curr_comm_function_id, seconds)

    def set_event(self, key: str, value: Any) -> None:
        cur_ctx = get_local_crawlos_context()
        if cur_ctx is not None:
            # Must call it within a workflow
            assert (
                cur_ctx.is_workflow()
            ), "set_event() must be called from within a workflow"
            attributes: TracedAttributes = {
                "name": "set_event",
            }
            with EnterCRAWLOSCommunicator(attributes) as ctx:
                self.sys_db.set_event(
                    ctx.workflow_uuid, ctx.curr_comm_function_id, key, value
                )
        else:
            # Cannot call it from outside of a workflow
            raise CRAWLOSException("set_event() must be called from within a workflow")

    def get_event(
        self, workflow_uuid: str, key: str, timeout_seconds: float = 60
    ) -> Any:
        cur_ctx = get_local_crawlos_context()
        if cur_ctx is not None and cur_ctx.is_within_workflow():
            # Call it within a workflow
            assert (
                cur_ctx.is_workflow()
            ), "get_event() must be called from within a workflow"
            attributes: TracedAttributes = {
                "name": "get_event",
            }
            with EnterCRAWLOSCommunicator(attributes) as ctx:
                ctx.function_id += 1
                timeout_function_id = ctx.function_id
                caller_ctx: GetEventWorkflowContext = {
                    "workflow_uuid": ctx.workflow_uuid,
                    "function_id": ctx.curr_comm_function_id,
                    "timeout_function_id": timeout_function_id,
                }
                return self.sys_db.get_event(
                    workflow_uuid, key, timeout_seconds, caller_ctx
                )
        else:
            # Directly call it outside of a workflow
            return self.sys_db.get_event(workflow_uuid, key, timeout_seconds)

    def execute_workflow_uuid(self, workflow_uuid: str) -> WorkflowHandle[Any]:
        """
        This function is used to execute a workflow by a UUID for recovery.
        """
        status = self.sys_db.get_workflow_status(workflow_uuid)
        if not status:
            raise CRAWLOSRecoveryError(workflow_uuid, "Workflow status not found")
        inputs = self.sys_db.get_workflow_inputs(workflow_uuid)
        if not inputs:
            raise CRAWLOSRecoveryError(workflow_uuid, "Workflow inputs not found")
        wf_func = self.workflow_info_map.get(status["name"], None)
        if not wf_func:
            raise CRAWLOSWorkflowFunctionNotFoundError(
                workflow_uuid, "Workflow function not found"
            )
        with CRAWLOSContextEnsure():
            ctx = assert_current_crawlos_context()
            request = status["request"]
            ctx.request = utils.deserialize(request) if request is not None else None
            if status["config_name"] is not None:
                config_name = status["config_name"]
                class_name = status["class_name"]
                iname = f"{class_name}/{config_name}"
                if iname not in self.instance_info_map:
                    raise CRAWLOSWorkflowFunctionNotFoundError(
                        workflow_uuid,
                        f"Cannot execute workflow because instance '{iname}' is not registered",
                    )
                with SetWorkflowUUID(workflow_uuid):
                    return self.start_workflow(
                        wf_func,
                        self.instance_info_map[iname],
                        *inputs["args"],
                        **inputs["kwargs"],
                    )
            elif status["class_name"] is not None:
                class_name = status["class_name"]
                if class_name not in self.class_info_map:
                    raise CRAWLOSWorkflowFunctionNotFoundError(
                        workflow_uuid,
                        f"Cannot execute workflow because class '{class_name}' is not registered",
                    )
                with SetWorkflowUUID(workflow_uuid):
                    return self.start_workflow(
                        wf_func,
                        self.class_info_map[class_name],
                        *inputs["args"],
                        **inputs["kwargs"],
                    )
            else:
                with SetWorkflowUUID(workflow_uuid):
                    return self.start_workflow(
                        wf_func, *inputs["args"], **inputs["kwargs"]
                    )

    def recover_pending_workflows(
        self, executor_ids: List[str] = ["local"]
    ) -> List[WorkflowHandle[Any]]:
        """
        Find all PENDING workflows and execute them.
        """
        workflow_handles: List[WorkflowHandle[Any]] = []
        for executor_id in executor_ids:
            if executor_id == "local" and os.environ.get("CRAWLOS__VMID"):
                crawlos_logger.debug(
                    f"Skip local recovery because it's running in a VM: {os.environ.get('CRAWLOS__VMID')}"
                )
            crawlos_logger.debug(
                f"Recovering pending workflows for executor: {executor_id}"
            )
            workflow_ids = self.sys_db.get_pending_workflows(executor_id)
            crawlos_logger.debug(f"Pending workflows: {workflow_ids}")

            for workflowID in workflow_ids:
                with SetWorkflowRecovery():
                    handle = self.execute_workflow_uuid(workflowID)
                workflow_handles.append(handle)

        crawlos_logger.info("Recovered pending workflows")
        return workflow_handles

    @classproperty
    def logger(cls) -> Logger:
        return crawlos_logger  # TODO get from context if appropriate...

    @classproperty
    def sql_session(cls) -> Session:
        ctx = assert_current_crawlos_context()
        assert (
            ctx.is_transaction()
        ), "sql_session is only available within a transaction."
        rv = ctx.sql_session
        assert rv
        return rv

    @classproperty
    def workflow_id(cls) -> str:
        ctx = assert_current_crawlos_context()
        assert (
            ctx.is_within_workflow()
        ), "workflow_id is only available within a workflow, transaction, or communicator."
        return ctx.workflow_uuid

    @classproperty
    def parent_workflow_id(cls) -> str:
        ctx = assert_current_crawlos_context()
        assert (
            ctx.is_within_workflow()
        ), "parent_workflow_id is only available within a workflow."
        return ctx.parent_workflow_uuid

    @classproperty
    def span(cls) -> Span:
        ctx = assert_current_crawlos_context()
        return ctx.get_current_span()

    @classproperty
    def request(cls) -> Optional["Request"]:
        ctx = assert_current_crawlos_context()
        return ctx.request


class CRAWLOSConfiguredInstance:
    def __init__(self, config_name: str, crawlos: Optional[CRAWLOS]) -> None:
        self.config_name = config_name
        if crawlos is not None:
            crawlos.register_instance(self)
