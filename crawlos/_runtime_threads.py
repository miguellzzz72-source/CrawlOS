"""Ownership of the daemon threads started by a CrawlOS runtime."""

import threading
from typing import Any, Callable, Optional

from ._logger import crawlos_logger


class RuntimeThreads:
    """Track successfully started threads and their intake stop signals."""

    def __init__(self) -> None:
        self.threads: list[threading.Thread] = []
        self.stop_events: list[threading.Event] = []
        self._lock = threading.Lock()
        self._closing = False

    def start(
        self,
        target: Callable[..., Any],
        args: tuple[Any, ...] = (),
        *,
        kwargs: Optional[dict[str, Any]] = None,
        name: Optional[str] = None,
        stop: Optional[threading.Event] = None,
    ) -> None:
        thread = threading.Thread(
            target=target, args=args, kwargs=kwargs, name=name, daemon=True
        )
        with self._lock:
            if self._closing:
                if stop is not None:
                    stop.set()
                return
            thread.start()
            self.threads.append(thread)
            if stop is not None:
                self.stop_events.append(stop)

    def stop_intake(self) -> None:
        with self._lock:
            self._closing = True
            events = tuple(self.stop_events)
        for event in events:
            event.set()

    def join(self) -> None:
        with self._lock:
            threads = tuple(self.threads)
        for thread in threads:
            if thread is threading.current_thread():
                continue
            thread.join(timeout=10.0)
            if thread.is_alive():
                crawlos_logger.warning(
                    f"Background thread {thread.name} did not exit within timeout"
                )
