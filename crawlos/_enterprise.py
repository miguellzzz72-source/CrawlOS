"""The contract between CRAWLOS and the crawlos-enterprise package.

Core declares here exactly what it uses from enterprise, and loads the package by
name only when a feature needs it. Enterprise imports these types and checks that
it satisfies them, so each side is verified against the contract on its own.

CRAWLOS Enterprise (the crawlos-enterprise package) is proprietary, not MIT-licensed like
this project. Its license (https://www.crawlos.dev/conductor-license) forbids modifying it, and
makes disabling or circumventing the entitlement checks here a material breach.
"""

from __future__ import annotations

import importlib
import json
import os
import threading
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    List,
    Mapping,
    Optional,
    Protocol,
    Sequence,
    Tuple,
    cast,
)
from urllib.parse import urlsplit, urlunsplit

from ._error import CRAWLOSInitializationError
from ._logger import crawlos_logger
from ._utils import GlobalParams

if TYPE_CHECKING:
    import sqlalchemy as sa

    from ._crawlos import CRAWLOS
    from ._enqueue_options import EnqueueOptions
    from ._external_storage import ExternalObjectRef, ExternalStore
    from ._serialization import Serializer, WorkflowSerializationFormat
    from ._sys_db import SendMessage, StepInfo, SystemDatabase, WorkflowStatus
    from ._workflow_archive import WorkflowArchive

# Receives a Conductor alert as (name, message, metadata).
AlertHandler = Callable[[str, str, Dict[str, str]], None]


class ConductorThread(Protocol):
    """The Conductor client, run as a background thread for the life of a CRAWLOS instance."""

    def start(self) -> None: ...

    def stop(self) -> None: ...


class ConductorClient(Protocol):
    """The Conductor connection of a CRAWLOSClient created with a conductor_key, run as a background thread for the
    life of the client. Each request is relayed by Conductor to an executor of the application.
    """

    def stop(self) -> None: ...

    def check_connection(self) -> None: ...

    def list_workflows(self, filters: Dict[str, Any]) -> List["WorkflowStatus"]: ...

    def workflow_handle(
        self, workflow_id: str, *, shard_key: Optional[str], is_async: bool
    ) -> Any: ...

    def retrieve_workflow(
        self, workflow_id: str, *, shard_key: Optional[str], is_async: bool
    ) -> Any: ...

    def await_first_workflow_id(
        self,
        workflow_ids: List[str],
        polling_interval: float,
        *,
        shard_keys: Dict[str, Optional[str]],
    ) -> str: ...

    def list_workflow_steps(
        self,
        workflow_id: str,
        *,
        load_output: bool,
        limit: Optional[int],
        offset: Optional[int],
        shard_key: Optional[str],
    ) -> List["StepInfo"]: ...

    def cancel_workflows(
        self,
        workflow_ids: List[str],
        *,
        cancel_children: bool,
        shard_key: Optional[str],
    ) -> None: ...

    def delete_workflows(
        self,
        workflow_ids: List[str],
        *,
        delete_children: bool,
        shard_key: Optional[str],
    ) -> None: ...

    def resume_workflows(
        self,
        workflow_ids: List[str],
        *,
        queue_name: Optional[str],
        queue_partition_key: Optional[str],
        shard_key: Optional[str],
    ) -> None: ...

    def fork_workflow(
        self,
        workflow_id: str,
        start_step: int,
        *,
        application_version: Optional[str],
        queue_name: Optional[str],
        queue_partition_key: Optional[str],
        replacement_children: Optional[Dict[str, str]],
        timeout_seconds: Optional[float],
        forked_workflow_id: Optional[str],
        shard_key: Optional[str],
    ) -> str: ...

    def enqueue(
        self,
        options: "EnqueueOptions",
        args: Tuple[Any, ...],
        kwargs: Dict[str, Any],
        *,
        parent_workflow_id: Optional[str],
        parent_shard_key: Optional[str],
        creator_xid: Optional[str],
    ) -> str: ...

    def send_bulk(
        self,
        messages: List["SendMessage"],
        *,
        serialization_type: Optional["WorkflowSerializationFormat"],
        send_to_forks: bool,
    ) -> None: ...

    def get_event(
        self,
        workflow_id: str,
        key: str,
        timeout_seconds: float,
        *,
        shard_key: Optional[str],
    ) -> Any: ...

    async def get_event_async(
        self,
        workflow_id: str,
        key: str,
        timeout_seconds: float,
        *,
        shard_key: Optional[str],
    ) -> Any: ...

    def update_workflow_attributes(
        self,
        workflow_id: str,
        attributes: Optional[Dict[str, Any]],
        *,
        merge: bool,
        shard_key: Optional[str],
    ) -> None: ...

    def set_workflow_delay(
        self,
        workflow_id: str,
        *,
        delay_seconds: Optional[float],
        delay_until_epoch_ms: Optional[int],
        shard_key: Optional[str],
    ) -> None: ...

    def rewind_workflow(
        self,
        workflow_id: str,
        start_step: Optional[int],
        *,
        application_version: Optional[str],
        queue_name: Optional[str],
        queue_partition_key: Optional[str],
        shard_key: Optional[str],
    ) -> None: ...

    async def await_first_workflow_id_async(
        self,
        workflow_ids: List[str],
        polling_interval: float,
        *,
        shard_keys: Dict[str, Optional[str]],
    ) -> str: ...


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


class ConductorClientFactory(Protocol):
    def __call__(
        self,
        *,
        app_name: str,
        conductor_url: str,
        conductor_key: str,
        serializer: "Serializer",
    ) -> ConductorClient: ...


class AutoUpgradePass(Protocol):
    """One tick of auto-upgrade"""

    def run(self, stop_event: threading.Event) -> int: ...

    def close(self) -> None: ...


class AutoUpgradePassFactory(Protocol):
    def __call__(self, crawlos: CRAWLOS, *, grace_sec: float) -> AutoUpgradePass: ...


class Suspend(Protocol):
    """Suspend mode for recv and sleep: a waiting recv or a sleep parks its workflow in
    the database as SUSPENDED instead of holding a thread; a send on the recv's topic,
    the recv timeout, or the end of the sleep re-enqueues it. The send side is core's
    (SystemDatabase._wake_receivers), so any sender wakes a parked recv."""

    def recv_suspend(
        self,
        workflow_uuid: str,
        function_id: int,
        timeout_function_id: int,
        topic: Optional[str],
        timeout_seconds: float,
    ) -> Any: ...

    def sleep_suspend(
        self, workflow_uuid: str, function_id: int, seconds: float
    ) -> float:
        """Checkpoints the sleep and parks the workflow until its end time, or returns
        the seconds to sleep in the thread when that end time is near or past."""
        ...

    def result_suspend(self, workflow_uuid: str, awaited_ids: List[str]) -> None:
        """Parks the workflow until any of awaited_ids completes, raising CRAWLOSWorkflowSuspendedError;
        returns when one is already complete or has no row."""
        ...

    def transition_suspended_workflows(self) -> None: ...


class SuspendFactory(Protocol):
    def __call__(self, sys_db: "SystemDatabase") -> Suspend: ...


class ShardedSystemDatabaseFactory(Protocol):
    """Builds the system database a sharded deployment uses, in place of core's Postgres one."""

    def __call__(
        self,
        *,
        system_database_url: str,
        engine_kwargs: Dict[str, Any],
        engine: Optional[Any],
        schema: Optional[str],
        serializer: "Serializer",
        executor_id: Optional[str],
        notification_listener_polling_interval_sec: float,
        polling_concurrency: Optional[int],
        app_name: Optional[str],
        retry_connection_errors: bool,
        observability_query_timeout_sec: Optional[float],
        idle_transaction_timeout_sec: Optional[float],
    ) -> "SystemDatabase": ...


class ExternalStorage(Protocol):
    """Stores and loads external objects for one CRAWLOS instance or client. Shard keys
    come from the caller's bindings, as for any other workflow-addressed write."""

    def store(
        self,
        value: Any,
        *,
        owner_workflow_id: str,
        serialization_type: Optional["WorkflowSerializationFormat"],
        key: Optional[str],
        store_id: Optional[str],
        cache: bool = False,
    ) -> "ExternalObjectRef[Any]": ...

    async def store_async(
        self,
        value: Any,
        *,
        owner_workflow_id: str,
        serialization_type: Optional["WorkflowSerializationFormat"],
        key: Optional[str],
        store_id: Optional[str],
        cache: bool = False,
    ) -> "ExternalObjectRef[Any]": ...

    def get(self, ref: "ExternalObjectRef[Any]", *, cache: bool = False) -> Any: ...

    async def get_async(
        self, ref: "ExternalObjectRef[Any]", *, cache: bool = False
    ) -> Any: ...

    # Drops what the workflow cached, once it has no execution left in this process.
    def release_workflow(self, workflow_id: str) -> None: ...


class ExternalStorageFactory(Protocol):
    def __call__(
        self,
        sys_db: "SystemDatabase",
        *,
        stores: Sequence["ExternalStore"],
        serializer: "Serializer",
        check_caller_owner: bool = False,
        is_active_workflow: Optional[Callable[[str], bool]] = None,
    ) -> ExternalStorage: ...


class Archiver(Protocol):
    """Copies workflows the system database marks archive_pending into a workflow archive."""

    def start(self) -> None: ...

    def stop(self) -> None: ...


class ArchiverFactory(Protocol):
    def __call__(self, crawlos: CRAWLOS, archive: "WorkflowArchive") -> Archiver: ...


class ArchivedWorkflowReader(Protocol):
    """Reads one archived snapshot. The returned function copies it into the system
    database, completed as of then, in conn's transaction or, given None, its own."""

    def __call__(
        self,
        sys_db: "SystemDatabase",
        archive: "WorkflowArchive",
        workflow_id: str,
        completed_at: int,
    ) -> Callable[[Optional[sa.Connection]], None]: ...


class Enterprise(Protocol):
    """What the top-level crawlos_enterprise module must provide."""

    # Properties rather than attributes, so implementations may provide any compatible callable.
    @property
    def ConductorWebsocket(self) -> ConductorFactory: ...

    @property
    def ConductorClient(self) -> ConductorClientFactory: ...

    @property
    def AutoUpgradePass(self) -> AutoUpgradePassFactory: ...

    @property
    def ShardedSystemDatabase(self) -> ShardedSystemDatabaseFactory: ...

    @property
    def Suspend(self) -> SuspendFactory: ...

    @property
    def ExternalStorage(self) -> ExternalStorageFactory: ...

    @property
    def Archiver(self) -> ArchiverFactory: ...

    @property
    def read_archived_workflow(self) -> ArchivedWorkflowReader: ...


# What needs the package without being an entitlement, for load()'s messages.
CONDUCTOR = "Connecting to CRAWLOS Conductor"
CONDUCTOR_CLIENT = "Creating a CRAWLOSClient with a conductor_key"


@dataclass(frozen=True)
class Feature:
    """A CRAWLOS Enterprise feature: the entitlement Conductor reports it under, how
    messages name it, and the CRAWLOSConfig key that turns it on, if one does."""

    entitlement: str
    description: str
    config_key: Optional[str] = None


AUTO_UPGRADE = Feature(
    "autoUpgrade", "Auto-upgrading workflows", config_key="auto_upgrade"
)
SHARDING = Feature("sharding", "Using a sharded system database", config_key="sharding")
SUSPEND = Feature(
    "suspendWorkflows", "Suspending workflows on recv", config_key="suspend_mode"
)
EXTERNAL_STORAGE = Feature(
    "externalStorage", "Using external storage", config_key="external_stores"
)
WORKFLOW_ARCHIVE = Feature(
    "workflowArchive", "Archiving workflows", config_key="workflow_archive"
)

# Every entitled feature; a new one is a Feature here, named by Conductor's camelCase key.
FEATURES: Tuple[Feature, ...] = (
    AUTO_UPGRADE,
    SHARDING,
    SUSPEND,
    EXTERNAL_STORAGE,
    WORKFLOW_ARCHIVE,
)


def enabled_features(config: Mapping[str, object]) -> List[Feature]:
    """The enterprise features a config turns on."""
    return [
        f for f in FEATURES if f.config_key is not None and config.get(f.config_key)
    ]


ENTITLEMENTS_PATH = "/v2/entitlements"
ENTITLEMENT_TIMEOUT_SEC = 10.0
# Conductor's machine-readable error code, in this header, for an org past its plan limit.
ERROR_CODE_HEADER = "X-CRAWLOS-Error"
PAST_LIMIT = "past_limit"
HOSTED_UNAVAILABLE = frozenset({403, 407, 408, 425, 429})
LICENSE_URL = "https://www.crawlos.dev/conductor-license"
LICENSE_NOTICE = (
    f"CRAWLOS Enterprise is licensed under the CRAWLOS Conductor Software License ({LICENSE_URL}), "
    "which makes disabling or circumventing this check a material breach."
)


HOSTED_CONDUCTOR_URL = "wss://cloud.crawlos.dev/conductor/v1alpha1"


def default_conductor_url() -> str:
    """The CRAWLOS-hosted Conductor, on the domain CRAWLOS_DOMAIN names."""
    return f"wss://{os.environ.get('CRAWLOS_DOMAIN', 'cloud.crawlos.dev')}/conductor/v1alpha1"


def entitlement_url(conductor_url: str) -> str:
    """The entitlement route of the Conductor at conductor_url, over HTTP(S)."""
    parts = urlsplit(conductor_url)
    scheme = {"wss": "https", "ws": "http"}.get(parts.scheme, parts.scheme)
    # The hosted websocket URL carries an API version; routes sit beside it.
    path = parts.path.rstrip("/")
    if path.endswith("/v1alpha1"):
        path = path[: -len("/v1alpha1")]
    # Without any user:password@, which would otherwise be sent and quoted in errors.
    host = parts.netloc.rpartition("@")[2]
    return urlunsplit((scheme, host, path + ENTITLEMENTS_PATH, "", ""))


class _NoRedirects(urllib.request.HTTPRedirectHandler):
    """Refuse redirects: following one would carry the key to whatever host it names."""

    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


def _fetch_entitlements(request: urllib.request.Request) -> Dict[str, bool]:
    """GET the key's org's entitlements, by entitlement name; a refused redirect surfaces
    as an HTTPError, and a malformed body as a ValueError."""
    # Built per call, so proxy settings are read when the check runs, not at import.
    opener = urllib.request.build_opener(_NoRedirects)
    with opener.open(request, timeout=ENTITLEMENT_TIMEOUT_SEC) as response:
        body = json.loads(response.read())
    entitlements = body.get("entitlements") if isinstance(body, dict) else None
    if not isinstance(entitlements, dict):
        raise ValueError("the response has no entitlements")
    return {name: value is True for name, value in entitlements.items()}


def _problem_detail(error: urllib.error.HTTPError) -> Optional[str]:
    """The reason Conductor gave in its JSON error body, or None if it sent none."""
    try:
        body = json.loads(error.read())
    except Exception:
        return None
    detail = (
        body.get("detail") or body.get("message") if isinstance(body, dict) else None
    )
    return str(detail) if detail else None


def _refusal(message: str) -> CRAWLOSInitializationError:
    return CRAWLOSInitializationError(f"{message} {LICENSE_NOTICE}")


# A license control: the CRAWLOS Enterprise license makes disabling or circumventing it a material breach.
def require_enterprise(
    features: Sequence[Feature],
    *,
    enterprise_key: Optional[str],
    conductor_key: Optional[str],
    conductor_url: Optional[str],
) -> None:
    """Enterprise features need Conductor to report the org entitled to each of them. A
    self-hosted Conductor may answer without a key; CRAWLOS Cloud passes without a check.
    """
    if not features or GlobalParams.crawlos_cloud:
        return
    names = " and ".join(f.description for f in features)
    entitlements = " and ".join(f.entitlement for f in features)
    key = enterprise_key or conductor_key
    target = conductor_url or default_conductor_url()
    key_hint = (
        "Set enterprise_key in your CRAWLOS configuration, or pass a "
        "conductor_key to CRAWLOS."
    )
    # Only a Conductor named explicitly is asked without a key, and never CRAWLOS's hosted one.
    if key is None and (not conductor_url or target == HOSTED_CONDUCTOR_URL):
        raise CRAWLOSInitializationError(f"{names} requires a CRAWLOS key. {key_hint}")
    url = entitlement_url(target)
    headers = {"User-Agent": f"crawlos/{GlobalParams.crawlos_version}"}
    if key is not None:
        headers["Authorization"] = f"Bearer {key}"
    try:
        granted = _fetch_entitlements(urllib.request.Request(url, headers=headers))
    except urllib.error.HTTPError as e:
        detail = _problem_detail(e)
        if e.code == 403 and e.headers.get(ERROR_CODE_HEADER) == PAST_LIMIT:
            raise _refusal(
                f"Your CRAWLOS organization is past its plan limit, so it is not entitled "
                f"to {entitlements} ({names}). Upgrade its plan to continue."
            ) from e
        reason = detail or str(e.reason)
        if target == HOSTED_CONDUCTOR_URL and e.code in HOSTED_UNAVAILABLE:
            pass  # An outage, handled below.
        elif e.code == 404 and detail is None:
            # A bare 404 is a missing route: a Conductor predating per-feature entitlements.
            raise _refusal(
                f"{names} requires an entitled CRAWLOS key, but Conductor at {url} has no "
                "entitlements route (HTTP 404). Upgrade Conductor, or check its URL."
            ) from e
        elif e.code == 401 and key is None:
            raise CRAWLOSInitializationError(
                f"{names} requires a CRAWLOS key: Conductor at {url} refused to check "
                f"without one (HTTP 401): {reason}. {key_hint}"
            ) from e
        elif e.code == 401:
            # An unknown key, or a user credential instead of an API key.
            raise _refusal(
                f"{names} requires a valid CRAWLOS key. Conductor at {url} rejected the "
                f"key (HTTP 401): {reason}"
            ) from e
        elif e.code < 500:
            # Any other refusal, such as the key's organization being gone, or a redirect.
            raise _refusal(
                f"{names} requires an entitled CRAWLOS key, but Conductor at {url} refused "
                f"the check (HTTP {e.code}): {reason}"
            ) from e
        failure = f"HTTP {e.code}: {detail}" if detail else f"HTTP {e.code}"
        cause: Exception = e
    except Exception as e:
        failure = str(e)
        cause = e
    else:
        missing = [f for f in features if not granted.get(f.entitlement, False)]
        if missing:
            raise _refusal(
                f"Your CRAWLOS organization is not entitled to "
                f"{' and '.join(f.entitlement for f in missing)} "
                f"({' and '.join(f.description for f in missing)}): its plan does not "
                "include it. Contact CRAWLOS to enable it."
            )
        return
    if target == HOSTED_CONDUCTOR_URL:
        crawlos_logger.warning(
            f"Could not verify the CRAWLOS key's entitlements with Conductor at {url} "
            f"({failure}); starting anyway."
        )
        return
    # Any other Conductor fails closed, so an unreachable URL cannot stand in for a key.
    raise _refusal(
        f"{names} requires an entitled CRAWLOS key, but checking it with Conductor at {url} "
        f"failed ({failure}). Retry once Conductor is reachable."
    ) from cause


def load(feature: str = CONDUCTOR) -> Enterprise:
    """Import crawlos_enterprise, telling an absent package apart from one that fails to import."""
    # crawlos_enterprise is proprietary: its license forbids modifying it or copying it beyond authorized use.
    try:
        return cast(Enterprise, importlib.import_module("crawlos_enterprise"))
    except ImportError as e:
        if isinstance(e, ModuleNotFoundError) and e.name == "crawlos_enterprise":
            raise CRAWLOSInitializationError(
                f'{feature} requires the crawlos-enterprise package. Install it with `pip install "crawlos[enterprise]"`.'
            ) from e
        # The package is present; it imports crawlos internals, so this is almost always a version mismatch.
        raise CRAWLOSInitializationError(
            f"The crawlos-enterprise package is installed but could not be imported by crawlos {GlobalParams.crawlos_version}. "
            f"The two must be the same version; upgrade both together. Cause: {e}"
        ) from e
