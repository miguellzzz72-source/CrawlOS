"""Queue definitions shared by durable runtime steps and standalone clients."""

from __future__ import annotations

from dataclasses import InitVar, dataclass
from typing import TYPE_CHECKING, Literal, Optional, TypedDict

from ._error import CRAWLOSException

if TYPE_CHECKING:
    import sqlalchemy as sa

    from ._queue import Queue
    from ._sys_db import SystemDatabase


QueueConflictResolution = Literal[
    "update_if_latest_version", "always_update", "never_update"
]

# CRAWLOS's own queues are named under this prefix, so users may not claim it.
RESERVED_QUEUE_NAME_PREFIX = "_crawlos_"


class QueueRateLimit(TypedDict):
    """
    Limit the maximum number of workflows from this queue that can be started in a given period.

    If the limit is 5 and the period is 10, no more than 5 functions can be
    started per 10 seconds.
    """

    limit: int
    period: float


def validate_queue(
    *,
    name: str,
    concurrency: Optional[int],
    worker_concurrency: Optional[int],
    polling_interval_sec: float,
    limiter: Optional[QueueRateLimit],
    global_concurrency: Optional[int] = None,
    partition_concurrency: Optional[int] = None,
    partition_worker_concurrency: Optional[int] = None,
    partition_limiter: Optional[QueueRateLimit] = None,
) -> None:
    """Validate queue configuration parameters, raising ValueError on bad input."""
    if name.startswith(RESERVED_QUEUE_NAME_PREFIX):
        raise ValueError(
            f"Queue name {name} is reserved: names starting with "
            f"'{RESERVED_QUEUE_NAME_PREFIX}' belong to CRAWLOS's internal queues."
        )
    if concurrency is not None and global_concurrency is not None:
        raise ValueError(
            "concurrency is deprecated in favor of global_concurrency; set only one of them"
        )
    if partition_concurrency is not None and partition_concurrency < 1:
        raise ValueError("partition_concurrency must be at least 1")
    if partition_worker_concurrency is not None and partition_worker_concurrency < 1:
        raise ValueError("partition_worker_concurrency must be at least 1")
    if partition_limiter is not None and (
        partition_limiter.get("limit") is None
        or partition_limiter.get("period") is None
    ):
        raise ValueError("partition_limiter must specify both 'limit' and 'period'")
    if (
        partition_worker_concurrency is not None
        and partition_concurrency is not None
        and partition_worker_concurrency > partition_concurrency
    ):
        raise ValueError(
            "partition_concurrency must be greater than or equal to partition_worker_concurrency"
        )
    if (
        partition_worker_concurrency is not None
        and worker_concurrency is not None
        and partition_worker_concurrency > worker_concurrency
    ):
        raise ValueError(
            "worker_concurrency must be greater than or equal to partition_worker_concurrency"
        )
    queue_concurrency = (
        concurrency if global_concurrency is None else global_concurrency
    )
    if (
        worker_concurrency is not None
        and queue_concurrency is not None
        and worker_concurrency > queue_concurrency
    ):
        raise ValueError(
            "concurrency must be greater than or equal to worker_concurrency"
        )
    if (
        partition_concurrency is not None
        and queue_concurrency is not None
        and partition_concurrency > queue_concurrency
    ):
        raise ValueError(
            "global_concurrency must be greater than or equal to partition_concurrency"
        )
    if (
        partition_worker_concurrency is not None
        and queue_concurrency is not None
        and partition_worker_concurrency > queue_concurrency
    ):
        raise ValueError(
            "concurrency must be greater than or equal to partition_worker_concurrency"
        )
    if polling_interval_sec <= 0.0:
        raise ValueError("polling_interval_sec must be positive")
    if limiter is not None and (
        limiter.get("limit") is None or limiter.get("period") is None
    ):
        raise ValueError("limiter must specify both 'limit' and 'period'")


@dataclass(frozen=True, slots=True, kw_only=True)
class QueueRegistration:
    name: str
    worker_concurrency: Optional[int]
    global_concurrency: Optional[int]
    partition_concurrency: Optional[int]
    partition_worker_concurrency: Optional[int]
    polling_interval_sec: float
    limiter: Optional[QueueRateLimit]
    partition_limiter: Optional[QueueRateLimit]
    concurrency: InitVar[Optional[int]] = None

    def __post_init__(self, concurrency: Optional[int]) -> None:
        validate_queue(
            name=self.name,
            concurrency=concurrency,
            global_concurrency=self.global_concurrency,
            worker_concurrency=self.worker_concurrency,
            partition_concurrency=self.partition_concurrency,
            partition_worker_concurrency=self.partition_worker_concurrency,
            partition_limiter=self.partition_limiter,
            polling_interval_sec=self.polling_interval_sec,
            limiter=self.limiter,
        )
        if concurrency is not None:
            object.__setattr__(self, "global_concurrency", concurrency)
        # A caller may reuse or mutate the input dictionaries during async handoff.
        if self.limiter is not None:
            object.__setattr__(self, "limiter", self.limiter.copy())
        if self.partition_limiter is not None:
            object.__setattr__(self, "partition_limiter", self.partition_limiter.copy())

    def persist(
        self,
        database: SystemDatabase,
        on_conflict: QueueConflictResolution,
        *,
        conn: Optional[sa.Connection] = None,
        app_version: Optional[str] = None,
        application_name: Optional[str] = None,
    ) -> tuple[bool, Queue]:
        """Resolve ownership in the caller's transaction and return the stored row."""
        if on_conflict == "always_update":
            update_existing = True
        elif on_conflict == "never_update":
            update_existing = False
        elif app_version is not None:
            latest = database.get_latest_application_version(conn=conn)
            update_existing = latest["version_name"] == app_version
        else:
            raise CRAWLOSException(
                "CRAWLOSClient.register_queue does not support "
                "on_conflict='update_if_latest_version' because clients are "
                "not associated with an application version. Use "
                "'always_update' or 'never_update'."
            )

        partition = self.partition_limiter
        inserted = database.upsert_queue(
            name=self.name,
            concurrency=self.global_concurrency,
            worker_concurrency=self.worker_concurrency,
            rate_limit_max=self.limiter["limit"] if self.limiter else None,
            rate_limit_period_sec=self.limiter["period"] if self.limiter else None,
            partition_concurrency=self.partition_concurrency,
            partition_worker_concurrency=self.partition_worker_concurrency,
            partition_rate_limit_max=partition["limit"] if partition else None,
            partition_rate_limit_period_sec=partition["period"] if partition else None,
            polling_interval_sec=self.polling_interval_sec,
            update_existing=update_existing,
            application_name=application_name,
            conn=conn,
        )
        queue = database.get_queue(
            self.name,
            client_system_database=database if app_version is None else None,
            conn=conn,
        )
        assert (
            queue is not None
        ), f"Queue {self.name} missing from database after upsert"
        return inserted, queue
