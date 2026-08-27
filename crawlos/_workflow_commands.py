from typing import TYPE_CHECKING, Optional

from crawlos._context import get_local_crawlos_context
from crawlos._utils import generate_uuid

from ._sys_db import SystemDatabase, WorkflowStatus

if TYPE_CHECKING:
    from ._crawlos import CRAWLOS


def get_workflow(
    sys_db: SystemDatabase,
    workflow_id: str,
    *,
    load_input: bool = True,
    load_output: bool = True,
) -> Optional[WorkflowStatus]:
    infos = sys_db.list_workflows(
        workflow_ids=[workflow_id],
        load_input=load_input,
        load_output=load_output,
    )
    if not infos:
        return None
    return infos[0]


def fork_workflow(
    sys_db: SystemDatabase,
    workflow_id: str,
    start_step: int,
    *,
    application_version: Optional[str],
    queue_name: Optional[str] = None,
    queue_partition_key: Optional[str] = None,
    replacement_children: Optional[dict[str, str]] = None,
    timeout_seconds: Optional[float] = None,
) -> str:
    if timeout_seconds is not None and not timeout_seconds > 0:
        raise Exception(
            f"Invalid workflow timeout {timeout_seconds}. Timeouts must be positive."
        )
    workflow_timeout_ms = (
        int(timeout_seconds * 1000) if timeout_seconds is not None else None
    )

    ctx = get_local_crawlos_context()
    if ctx is not None and len(ctx.id_assigned_for_next_workflow) > 0:
        forked_workflow_id = ctx.id_assigned_for_next_workflow
        ctx.id_assigned_for_next_workflow = ""
    else:
        forked_workflow_id = generate_uuid()
    sys_db.fork_workflow(
        [workflow_id],
        [forked_workflow_id],
        [start_step],
        application_version=application_version,
        queue_name=queue_name,
        queue_partition_key=queue_partition_key,
        replacement_children=replacement_children,
        workflow_timeout_ms=workflow_timeout_ms,
    )
    return forked_workflow_id


def delete_workflow(
    crawlos: "CRAWLOS", workflow_ids: list[str], *, delete_children: bool
) -> None:
    """Delete workflows and all their associated data.

    If delete_children is True, also deletes all child workflows recursively.
    """
    all_ids = list(workflow_ids)
    if delete_children:
        for wfid in workflow_ids:
            all_ids.extend(crawlos._sys_db.get_workflow_children(wfid))
    crawlos._sys_db.delete_workflows(all_ids)
    if crawlos._app_db:
        crawlos._app_db.delete_transaction_outputs(all_ids)


# Default number of rows deleted per garbage collection batch
DEFAULT_GC_BATCH_SIZE = 10_000


def garbage_collect(
    crawlos: "CRAWLOS",
    cutoff_epoch_timestamp_ms: Optional[int],
    rows_threshold: Optional[int],
    *,
    batch_size: Optional[int] = DEFAULT_GC_BATCH_SIZE,
) -> None:
    if cutoff_epoch_timestamp_ms is None and rows_threshold is None:
        return
    cutoff = crawlos._sys_db.garbage_collect(
        cutoff_epoch_timestamp_ms=cutoff_epoch_timestamp_ms,
        rows_threshold=rows_threshold,
        batch_size=batch_size,
    )
    # The application database is deprecated: only pay for its cleanup when one exists.
    if cutoff is not None and crawlos._app_db is not None:
        retained_ids = crawlos._sys_db.list_retained_workflow_ids(cutoff)
        crawlos._app_db.garbage_collect(cutoff, retained_ids, batch_size=batch_size)


def global_timeout(crawlos: "CRAWLOS", cutoff_epoch_timestamp_ms: int) -> None:
    # IDs only, so a bulk timeout does not deserialize every row's inputs and outputs.
    for workflow_id in crawlos._sys_db.list_timed_out_workflow_ids(
        cutoff_epoch_timestamp_ms
    ):
        crawlos.cancel_workflow(workflow_id)
