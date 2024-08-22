from enum import Enum
from typing import Optional


class CRAWLOSException(Exception):
    def __init__(self, message: str, crawlos_error_code: Optional[int] = None):
        self.message = message
        self.crawlos_error_code = crawlos_error_code
        super().__init__(self.message)

    def __str__(self) -> str:
        if self.crawlos_error_code:
            return f"CRAWLOS Error {self.crawlos_error_code}: {self.message}"
        return f"CRAWLOS Error: {self.message}"


class CRAWLOSErrorCode(Enum):
    ConflictingUUIDError = 1
    RecoveryError = 2
    InitializationError = 3
    WorkflowFunctionNotFound = 4
    NonExistentWorkflowError = 5
    DuplicateWorkflowEventError = 6
    CommunicatorMaxRetriesExceeded = 7
    NotAuthorized = 8


class CRAWLOSWorkflowConflictUUIDError(CRAWLOSException):
    def __init__(self, workflow_uuid: str):
        super().__init__(
            f"Conflicting workflow UUID {workflow_uuid}",
            crawlos_error_code=CRAWLOSErrorCode.ConflictingUUIDError.value,
        )


class CRAWLOSRecoveryError(CRAWLOSException):
    def __init__(self, workflow_uuid: str, message: Optional[str] = None):
        super().__init__(
            f"Recovery error for workflow UUID {workflow_uuid}: {message}",
            crawlos_error_code=CRAWLOSErrorCode.RecoveryError.value,
        )


class CRAWLOSInitializationError(CRAWLOSException):
    def __init__(self, message: str):
        super().__init__(
            f"Error initializing CRAWLOS: {message}",
            CRAWLOSErrorCode.InitializationError.value,
        )


class CRAWLOSWorkflowFunctionNotFoundError(CRAWLOSException):
    def __init__(self, workflow_uuid: str, message: Optional[str] = None):
        super().__init__(
            f"Workflow function not found for workflow UUID {workflow_uuid}: {message}",
            crawlos_error_code=CRAWLOSErrorCode.WorkflowFunctionNotFound.value,
        )


class CRAWLOSNonExistentWorkflowError(CRAWLOSException):
    def __init__(self, destination_uuid: str):
        super().__init__(
            f"Sent to non-existent destination workflow UUID: {destination_uuid}",
            crawlos_error_code=CRAWLOSErrorCode.NonExistentWorkflowError.value,
        )


class CRAWLOSDuplicateWorkflowEventError(CRAWLOSException):
    def __init__(self, workflow_uuid: str, key: str):
        super().__init__(
            f"Workflow {workflow_uuid} has already emitted an event with key {key}",
            crawlos_error_code=CRAWLOSErrorCode.DuplicateWorkflowEventError.value,
        )


class CRAWLOSNotAuthorizedError(CRAWLOSException):
    def __init__(self, msg: str):
        super().__init__(
            msg,
            crawlos_error_code=CRAWLOSErrorCode.NotAuthorized.value,
        )


class CRAWLOSCommunicatorMaxRetriesExceededError(CRAWLOSException):
    def __init__(self) -> None:
        super().__init__(
            "Communicator reached maximum retries.",
            crawlos_error_code=CRAWLOSErrorCode.CommunicatorMaxRetriesExceeded.value,
        )
