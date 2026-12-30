"""Schedule checkpoints store serialized rows. Decode only at the API boundary."""

from typing import Callable, Optional, TypeVar

import sqlalchemy as sa

from ._context import CRAWLOSContext, EnterCRAWLOSStepCtx
from ._serialization import Serializer, safe_deserialize_schedule_context
from ._sys_db import SystemDatabase, WorkflowSchedule

T = TypeVar("T")


def decode_schedule(serializer: Serializer, row: WorkflowSchedule) -> WorkflowSchedule:
    result = row.copy()
    result["context"] = safe_deserialize_schedule_context(
        serializer, row["schedule_name"], serialized_context=row["context"]
    )
    return result


class ScheduleStore:
    def __init__(self, db: SystemDatabase, context: Optional[CRAWLOSContext]):
        self.db = db
        self.context = context

    def execute(
        self, name: str, operation: Callable[[Optional[sa.Connection]], T]
    ) -> T:
        if self.context is None or not self.context.is_workflow():
            return operation(None)
        # Both the trace name and durable identifier must survive workflow replay.
        with EnterCRAWLOSStepCtx({"name": name}, self.context) as step:
            return self.db.call_txn_as_step(
                step.workflow_id,
                step.curr_step_function_id,
                f"CRAWLOS.{name}",
                operation,
            )

    def create(self, operation: Callable[[sa.Connection], None]) -> None:
        def insert(conn: Optional[sa.Connection]) -> None:
            if conn is None:
                with self.db.engine.begin() as transaction:
                    operation(transaction)
            else:
                operation(conn)

        self.execute("createSchedule", insert)
