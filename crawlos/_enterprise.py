"""The contract between CRAWLOS and the crawlos-enterprise package.

Core declares here exactly what it uses from enterprise, and loads the package by
name only when a feature needs it. Enterprise imports these types and checks that
it satisfies them, so each side is verified against the contract on its own.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any, Callable, Dict, Optional, Protocol, cast

from ._error import CRAWLOSInitializationError
from ._utils import GlobalParams

if TYPE_CHECKING:
    from ._crawlos import CRAWLOS

# Receives a Conductor alert as (name, message, metadata).
AlertHandler = Callable[[str, str, Dict[str, str]], None]


class ConductorThread(Protocol):
    """The Conductor client, run as a background thread for the life of a CRAWLOS instance."""

    def start(self) -> None: ...

    def stop(self) -> None: ...


class ConductorFactory(Protocol):
    def __call__(
        self,
        crawlos: CRAWLOS,
        *,
        app_name: str,
        conductor_url: str,
        conductor_key: str,
        executor_metadata: Optional[Dict[str, Any]],
        metadata_only_mode: bool,
        alert_handler: Optional[AlertHandler],
    ) -> ConductorThread: ...


class Enterprise(Protocol):
    """What the top-level crawlos_enterprise module must provide."""

    # A property rather than an attribute, so implementations may provide any compatible callable.
    @property
    def ConductorWebsocket(self) -> ConductorFactory: ...


def load() -> Enterprise:
    """Import crawlos_enterprise, telling an absent package apart from one that fails to import."""
    try:
        return cast(Enterprise, importlib.import_module("crawlos_enterprise"))
    except ImportError as e:
        if isinstance(e, ModuleNotFoundError) and e.name == "crawlos_enterprise":
            raise CRAWLOSInitializationError(
                'Connecting to CRAWLOS Conductor requires the crawlos-enterprise package. Install it with `pip install "crawlos[enterprise]"`.'
            ) from e
        # The package is present; it imports crawlos internals, so this is almost always a version mismatch.
        raise CRAWLOSInitializationError(
            f"The crawlos-enterprise package is installed but could not be imported by crawlos {GlobalParams.crawlos_version}. "
            f"The two must be the same version; upgrade both together. Cause: {e}"
        ) from e
