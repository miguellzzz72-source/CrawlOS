"""Auto-upgrade wiring in core: who enrolls, when launch refuses, which key the
entitlement is checked with, and the thread's lifecycle. The enterprise package and
the entitlement call are stood in for, so this runs without either; the pass itself
(the queries) is tested in crawlos-enterprise and the HTTP call in test_enterprise."""

import threading
import types
from typing import Any, Generator, List, Optional, Tuple, cast

import pytest

from crawlos import CRAWLOS, CRAWLOSConfig
from crawlos import _enterprise as enterprise_module
from crawlos._auto_upgrade import AutoUpgradeThread
from crawlos._error import CRAWLOSInitializationError

from .conftest import retry_until_success

# The stand-in package has no sharded system database, and auto-upgrade isn't shard-aware.
pytestmark = pytest.mark.usefixtures("skip_with_sharding")


class _NoopConductor:
    def __init__(self, *args: object, **kwargs: object) -> None:
        pass

    def start(self) -> None:
        pass

    def stop(self) -> None:
        pass


class _RecordingPass:
    """Satisfies crawlos._enterprise.AutoUpgradePass, recording every call."""

    instances: List["_RecordingPass"] = []

    def __init__(self, crawlos: CRAWLOS, *, grace_sec: float) -> None:
        self.crawlos = crawlos
        self.grace_sec = grace_sec
        self.runs: List[threading.Event] = []
        self.closes = 0
        self.closed = threading.Event()
        self.events: List[str] = []
        self.run_error: Optional[Exception] = None
        self.close_error: Optional[Exception] = None
        self.block_until_stopped = False
        _RecordingPass.instances.append(self)

    def run(self, stop_event: threading.Event) -> int:
        self.events.append("run-start")
        self.runs.append(stop_event)
        if self.run_error is not None:
            raise self.run_error
        if self.block_until_stopped:
            stop_event.wait()
        self.events.append("run-end")
        return 0

    def close(self) -> None:
        self.events.append("close")
        self.closes += 1
        self.closed.set()
        if self.close_error is not None:
            raise self.close_error


class _EntitlementStandIn:
    """Stands in for require_enterprise: insists on a key as the real one does, records
    the keys checked, and fails on demand."""

    def __init__(self) -> None:
        self.checked: List[str] = []
        self.conductor_urls: List[Optional[str]] = []
        self.error: Optional[CRAWLOSInitializationError] = None

    def __call__(
        self,
        features: List[enterprise_module.Feature],
        *,
        enterprise_key: Optional[str],
        conductor_key: Optional[str],
        conductor_url: Optional[str],
    ) -> None:
        if not features:
            return
        assert features == [enterprise_module.AUTO_UPGRADE]
        key = enterprise_key or conductor_key
        if key is None:
            raise CRAWLOSInitializationError(
                f"{enterprise_module.AUTO_UPGRADE.description} requires a CRAWLOS key."
            )
        self.checked.append(key)
        self.conductor_urls.append(conductor_url)
        if self.error is not None:
            raise self.error


@pytest.fixture()
def entitlement(monkeypatch: pytest.MonkeyPatch) -> _EntitlementStandIn:
    stand_in = _EntitlementStandIn()
    monkeypatch.setattr(enterprise_module, "require_enterprise", stand_in)
    return stand_in


@pytest.fixture()
def enterprise_stand_in(
    monkeypatch: pytest.MonkeyPatch, entitlement: _EntitlementStandIn
) -> Generator[None, Any, None]:
    _RecordingPass.instances = []
    monkeypatch.setattr(
        enterprise_module,
        "load",
        lambda *args: types.SimpleNamespace(
            ConductorWebsocket=_NoopConductor, AutoUpgradePass=_RecordingPass
        ),
    )
    CRAWLOS.destroy(destroy_registry=True)
    yield
    CRAWLOS.destroy(destroy_registry=True)


def _conductor_config(config: CRAWLOSConfig, **overrides: Any) -> CRAWLOSConfig:
    return cast(
        CRAWLOSConfig,
        {
            **config,
            "conductor_key": "test-key",
            "conductor_url": "ws://127.0.0.1:1",
            "auto_upgrade_interval_sec": 0.05,
            "auto_upgrade_grace_sec": 7.5,
            **overrides,
        },
    )


def _wait_for_runs(upgrade_pass: _RecordingPass, count: int) -> None:
    def enough() -> None:
        assert len(upgrade_pass.runs) >= count

    retry_until_success(enough, interval=0.05, max_attempts=100)


# --- Gating -------------------------------------------------------------------


def test_auto_upgrade_requires_a_key(
    config: CRAWLOSConfig, cleanup_test_databases: None, enterprise_stand_in: None
) -> None:
    with pytest.raises(CRAWLOSInitializationError, match="requires a CRAWLOS key"):
        CRAWLOS(config={**config, "auto_upgrade": True})

    # The refused instance leaves nothing behind.
    CRAWLOS.destroy(destroy_registry=True)
    CRAWLOS(config=config)
    CRAWLOS.launch()


def test_opted_in_workflow_requires_a_key_at_launch(
    config: CRAWLOSConfig,
    cleanup_test_databases: None,
    enterprise_stand_in: None,
    entitlement: _EntitlementStandIn,
) -> None:
    # The config is off and no key is given, so construction passes...
    CRAWLOS(config=config)

    @CRAWLOS.workflow(auto_upgrade=True)
    def wants_upgrade() -> None:
        pass

    # ...but the workflow's opt-in needs a key, which only launch can tell.
    with pytest.raises(CRAWLOSInitializationError, match="requires a CRAWLOS key"):
        CRAWLOS.launch()
    assert entitlement.checked == []
    assert _RecordingPass.instances == []


def test_construction_refuses_when_the_config_flag_is_not_entitled(
    config: CRAWLOSConfig,
    cleanup_test_databases: None,
    enterprise_stand_in: None,
    entitlement: _EntitlementStandIn,
) -> None:
    # The config turns the feature on, so the constructor checks it, before any state exists.
    entitlement.error = CRAWLOSInitializationError("plan does not include it")
    with pytest.raises(CRAWLOSInitializationError, match="plan does not include it"):
        CRAWLOS(config=_conductor_config(config, auto_upgrade=True))
    assert entitlement.checked == ["test-key"]
    assert _RecordingPass.instances == []

    # The refused instance leaves nothing behind.
    CRAWLOS.destroy(destroy_registry=True)
    CRAWLOS(config=config)
    CRAWLOS.launch()


def test_launch_refuses_when_an_opted_in_workflow_is_not_entitled(
    config: CRAWLOSConfig,
    cleanup_test_databases: None,
    enterprise_stand_in: None,
    entitlement: _EntitlementStandIn,
) -> None:
    # The config is off, so construction checks nothing...
    crawlos = CRAWLOS(config=_conductor_config(config))
    assert entitlement.checked == []

    @CRAWLOS.workflow(auto_upgrade=True)
    def wants_upgrade() -> None:
        pass

    # ...and the workflow's opt-in is checked at launch, which refuses.
    entitlement.error = CRAWLOSInitializationError("plan does not include it")
    with pytest.raises(CRAWLOSInitializationError, match="plan does not include it"):
        CRAWLOS.launch()
    assert entitlement.checked == ["test-key"]
    assert crawlos.auto_upgrader is None
    assert _RecordingPass.instances == []


def test_entitlement_is_checked_with_the_enterprise_key_first(
    config: CRAWLOSConfig,
    cleanup_test_databases: None,
    enterprise_stand_in: None,
    entitlement: _EntitlementStandIn,
) -> None:
    # Both keys given: the enterprise key is the one checked.
    crawlos = CRAWLOS(
        config=_conductor_config(
            config, auto_upgrade=True, enterprise_key="enterprise-key"
        )
    )

    @CRAWLOS.workflow()
    def inherits() -> None:
        pass

    CRAWLOS.launch()
    # Checked once, at construction: launch does not ask again for the config flag.
    assert entitlement.checked == ["enterprise-key"]
    # The self-hosted Conductor configured is the one asked about the entitlement.
    assert entitlement.conductor_urls == ["ws://127.0.0.1:1"]
    assert crawlos.auto_upgrader is not None
    CRAWLOS.destroy(destroy_registry=True)

    # The enterprise key alone is enough: no Conductor connection is needed, and
    # with no Conductor configured the check goes to CRAWLOS Cloud.
    crawlos = CRAWLOS(
        config={
            **config,
            "auto_upgrade": True,
            "enterprise_key": "enterprise-key",
            "auto_upgrade_interval_sec": 0.05,
        }
    )

    @CRAWLOS.workflow()
    def standalone() -> None:
        pass

    CRAWLOS.launch()
    assert entitlement.checked == ["enterprise-key", "enterprise-key"]
    assert entitlement.conductor_urls == ["ws://127.0.0.1:1", None]
    assert crawlos.conductor_websocket is None
    assert crawlos.auto_upgrader is not None
    assert crawlos.auto_upgrader.is_alive()


# --- Enrollment ---------------------------------------------------------------


def test_workflows_enroll_by_flag_then_by_config(
    config: CRAWLOSConfig, cleanup_test_databases: None, enterprise_stand_in: None
) -> None:
    crawlos = CRAWLOS(config=_conductor_config(config))

    @CRAWLOS.workflow(auto_upgrade=True)
    def opted_in() -> None:
        pass

    @CRAWLOS.workflow(auto_upgrade=False)
    def opted_out() -> None:
        pass

    @CRAWLOS.workflow()
    def inherits() -> None:
        pass

    class Jobs:
        @staticmethod
        @CRAWLOS.workflow()
        def method() -> None:
            pass

    # Names are the qualnames stored in workflow_status.name.
    assert crawlos._registry.auto_upgradable_workflows(default=False) == [
        opted_in.__qualname__
    ]
    assert sorted(crawlos._registry.auto_upgradable_workflows(default=True)) == sorted(
        [Jobs.method.__qualname__, inherits.__qualname__, opted_in.__qualname__]
    )
    # The config is off, so only the explicit opt-in enrolls.
    assert crawlos._auto_upgradable_workflows() == [opted_in.__qualname__]


def test_no_thread_without_enrolled_workflows(
    config: CRAWLOSConfig,
    cleanup_test_databases: None,
    enterprise_stand_in: None,
    entitlement: _EntitlementStandIn,
) -> None:
    # A key is given, but nothing enrolls: the config is off and the one workflow opts out.
    crawlos = CRAWLOS(config=_conductor_config(config))

    @CRAWLOS.workflow(auto_upgrade=False)
    def opted_out() -> None:
        pass

    CRAWLOS.launch()
    assert crawlos.auto_upgrader is None
    assert _RecordingPass.instances == []
    # So no entitlement is checked either.
    assert entitlement.checked == []


# --- Thread lifecycle through CRAWLOS ---------------------------------------------


def test_thread_runs_the_pass_until_destroy(
    config: CRAWLOSConfig,
    cleanup_test_databases: None,
    enterprise_stand_in: None,
    entitlement: _EntitlementStandIn,
) -> None:
    crawlos = CRAWLOS(config=_conductor_config(config, auto_upgrade=True))

    @CRAWLOS.workflow()
    def inherits() -> None:
        pass

    CRAWLOS.launch()
    # The config's flag reaches the instance: the unflagged workflow enrolls, and the
    # Conductor key stands in for the enterprise key.
    assert crawlos._auto_upgradable_workflows() == [inherits.__qualname__]
    assert entitlement.checked == ["test-key"]
    upgrader = crawlos.auto_upgrader
    assert upgrader is not None
    assert upgrader.is_alive()
    assert upgrader.interval_sec == 0.05

    # The pass was built from this instance with the configured grace, and ticks on
    # the configured interval.
    [upgrade_pass] = _RecordingPass.instances
    assert upgrade_pass.crawlos is crawlos
    assert upgrade_pass.grace_sec == 7.5
    _wait_for_runs(upgrade_pass, 3)
    assert all(evt is upgrader.stop_event for evt in upgrade_pass.runs)

    CRAWLOS.destroy(destroy_registry=True)
    assert not upgrader.is_alive()
    assert upgrade_pass.closes == 1
    # Nothing ticks after destroy.
    runs = len(upgrade_pass.runs)
    threading.Event().wait(0.2)
    assert len(upgrade_pass.runs) == runs


def test_destroy_runs_the_pass_through_the_workflow_drain(
    config: CRAWLOSConfig, cleanup_test_databases: None, enterprise_stand_in: None
) -> None:
    crawlos = CRAWLOS(config=_conductor_config(config, auto_upgrade=True))
    started = threading.Event()
    # What the workflow saw while the drain waited on it:
    # (passes kept running, thread alive, pass closed).
    seen: List[Tuple[bool, bool, bool]] = []

    @CRAWLOS.workflow()
    def still_running() -> None:
        upgrader = crawlos.auto_upgrader
        assert upgrader is not None
        started.set()
        # Destroy has begun once the instance is no longer initialized.
        while crawlos._initialized:
            threading.Event().wait(0.01)
        runs = len(upgrade_pass.runs)
        # Gives up well before the drain does, so a thread stopped before the drain is caught.
        deadline = threading.Event()
        timer = threading.Timer(5, deadline.set)
        timer.start()
        # More than the one pass a stop could have left in flight.
        while len(upgrade_pass.runs) < runs + 3 and not deadline.is_set():
            threading.Event().wait(0.01)
        timer.cancel()
        seen.append(
            (
                len(upgrade_pass.runs) >= runs + 3,
                upgrader.is_alive(),
                upgrade_pass.closed.is_set(),
            )
        )

    CRAWLOS.launch()
    [upgrade_pass] = _RecordingPass.instances
    upgrader = crawlos.auto_upgrader
    assert upgrader is not None
    _wait_for_runs(upgrade_pass, 1)

    CRAWLOS.start_workflow(still_running)
    assert started.wait(timeout=10)

    # The drain waits on the workflow, which waits on passes run during the drain.
    CRAWLOS.destroy(destroy_registry=True, workflow_completion_timeout_sec=30)
    assert seen == [(True, True, False)]
    # Once the drain is over, the thread stops and the pass closes.
    assert not upgrader.is_alive()
    assert upgrade_pass.closes == 1


def test_default_interval(
    config: CRAWLOSConfig, cleanup_test_databases: None, enterprise_stand_in: None
) -> None:
    crawlos = CRAWLOS(
        config=_conductor_config(
            config,
            auto_upgrade=True,
            auto_upgrade_interval_sec=None,
            auto_upgrade_grace_sec=None,
        )
    )

    @CRAWLOS.workflow()
    def inherits() -> None:
        pass

    CRAWLOS.launch()
    assert crawlos.auto_upgrader is not None
    assert crawlos.auto_upgrader.interval_sec == 30.0
    [upgrade_pass] = _RecordingPass.instances
    assert upgrade_pass.grace_sec == 0.0


# --- Thread lifecycle in isolation --------------------------------------------


def _thread(
    upgrade_pass: _RecordingPass, interval_sec: float = 0.01
) -> AutoUpgradeThread:
    return AutoUpgradeThread(cast(CRAWLOS, None), upgrade_pass, interval_sec=interval_sec)


def test_pass_failure_does_not_stop_the_thread(enterprise_stand_in: None) -> None:
    upgrade_pass = _RecordingPass(cast(CRAWLOS, None), grace_sec=0.0)
    upgrade_pass.run_error = RuntimeError("boom")
    thread = _thread(upgrade_pass)
    thread.start()
    try:
        _wait_for_runs(upgrade_pass, 3)
    finally:
        thread.stop()
    assert not thread.is_alive()


def test_stop_lets_a_pass_in_flight_finish_before_closing(
    enterprise_stand_in: None,
) -> None:
    upgrade_pass = _RecordingPass(cast(CRAWLOS, None), grace_sec=0.0)
    upgrade_pass.block_until_stopped = True
    thread = _thread(upgrade_pass)
    thread.start()
    _wait_for_runs(upgrade_pass, 1)

    thread.stop()
    assert not thread.is_alive()
    # The pass saw the stop event, returned, and only then was closed.
    assert upgrade_pass.events == ["run-start", "run-end", "close"]
