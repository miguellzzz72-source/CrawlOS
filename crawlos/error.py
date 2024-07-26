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


ConflictingUUIDError = 1


class CRAWLOSWorkflowConflictUUIDError(CRAWLOSException):
    def __init__(self, workflow_uuid: str):
        super().__init__(
            f"Conflicting UUID {workflow_uuid}", crawlos_error_code=ConflictingUUIDError
        )
