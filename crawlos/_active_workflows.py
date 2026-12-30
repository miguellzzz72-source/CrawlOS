"""Thread-safe registrations for direct, queued and resumed executions."""

import threading
from collections import Counter
from contextlib import AbstractContextManager
from types import TracebackType
from typing import Callable, List, Literal, Optional, Tuple, Type, TypeVar

_Key = TypeVar("_Key")


def _release_count(counts: Counter[_Key], key: _Key) -> None:
    if counts[key] == 1:
        del counts[key]
    else:
        counts[key] -= 1


QueueBucket = Optional[Tuple[str, Optional[str]]]


class ActiveWorkflowEntry:
    """One execution's registration; release is idempotent, so it can run both before a park and in a finally."""

    def __init__(
        self, active: "ActiveWorkflowById", key: str, bucket: QueueBucket
    ) -> None:
        self._active = active
        self._key = key
        self._bucket = bucket
        self._released = False

    def release(self) -> None:
        self._active._remove(self)


class _ReleaseOnExit(AbstractContextManager[None, Literal[False]]):
    """Releases the entries it registered on any exit, including an async cancellation."""

    def __init__(self, active: "ActiveWorkflowById") -> None:
        self._active = active
        self._lock = threading.Lock()
        self._closed = False
        self._entries: List[ActiveWorkflowEntry] = []

    def add(self, key: str) -> ActiveWorkflowEntry:
        entry = self._active.add(key)
        with self._lock:
            if not self._closed:
                self._entries.append(entry)
                return entry
        # Exited already: a cancelled async call's worker thread got here late.
        entry.release()
        return entry

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> Literal[False]:
        with self._lock:
            self._closed = True
            entries, self._entries = self._entries, []
        for entry in entries:
            entry.release()
        return False


class ActiveWorkflowById:
    """Index executions by workflow, queue and partition under the same lock.

    Resumed executions may overlap. Each entry owns one count in its original
    bucket, even if a newer execution has already moved to a different queue.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._workflows: Counter[str] = Counter()
        self._queues: Counter[str] = Counter()
        self._partitions: Counter[Tuple[str, Optional[str]]] = Counter()
        self.on_idle: Optional[Callable[[str], None]] = None

    def add(
        self,
        key: str,
        queue_name: Optional[str] = None,
        queue_partition_key: Optional[str] = None,
    ) -> ActiveWorkflowEntry:
        bucket = (queue_name, queue_partition_key) if queue_name is not None else None
        entry = ActiveWorkflowEntry(self, key, bucket)
        with self._lock:
            self._workflows[key] += 1
            if bucket is not None:
                self._queues[bucket[0]] += 1
                self._partitions[bucket] += 1
        return entry

    def _remove(self, entry: ActiveWorkflowEntry) -> None:
        with self._lock:
            if entry._released:
                return
            entry._released = True
            _release_count(self._workflows, entry._key)
            bucket = entry._bucket
            if bucket is not None:
                _release_count(self._queues, bucket[0])
                _release_count(self._partitions, bucket)
            callback = self.on_idle if entry._key not in self._workflows else None
        # The callback can re-enter the registry or perform storage I/O.
        if callback is not None:
            callback(entry._key)

    def is_active(self, key: str) -> bool:
        with self._lock:
            return key in self._workflows

    def activeList(self) -> List[str]:
        with self._lock:
            return list(self._workflows)

    def count_for_queue(self, queue_name: str) -> int:
        with self._lock:
            return self._queues[queue_name]

    def count_for_partition(
        self, queue_name: str, queue_partition_key: Optional[str]
    ) -> int:
        with self._lock:
            return self._partitions[queue_name, queue_partition_key]
