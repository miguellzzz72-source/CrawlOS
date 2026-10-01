"""The seam to crawlos-enterprise: what core reports when the package is absent or
broken, and that a refused construction leaves nothing behind."""

import types
from typing import Any

import pytest

from crawlos import CRAWLOS, CRAWLOSConfig
from crawlos import _enterprise as enterprise_module
from crawlos._error import CRAWLOSInitializationError
from crawlos._utils import GlobalParams


def _import_raises(monkeypatch: pytest.MonkeyPatch, error: ImportError) -> None:
    def import_module(name: str) -> Any:
        raise error

    monkeypatch.setattr(
        enterprise_module,
        "importlib",
        types.SimpleNamespace(import_module=import_module),
    )


def test_absent_package_gets_the_install_hint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _import_raises(
        monkeypatch,
        ModuleNotFoundError(
            "No module named 'crawlos_enterprise'", name="crawlos_enterprise"
        ),
    )
    with pytest.raises(
        CRAWLOSInitializationError, match=r"pip install \"crawlos\[enterprise\]\""
    ):
        enterprise_module.load()


@pytest.mark.parametrize(
    "error",
    [
        ImportError("cannot import name 'get_workflow' from 'crawlos._workflow_commands'"),
        ModuleNotFoundError("No module named 'websockets'", name="websockets"),
    ],
)
def test_broken_package_is_not_reported_as_absent(
    monkeypatch: pytest.MonkeyPatch, error: ImportError
) -> None:
    _import_raises(monkeypatch, error)
    with pytest.raises(CRAWLOSInitializationError) as raised:
        enterprise_module.load()
    message = str(raised.value)
    assert "is installed but could not be imported" in message
    assert str(error) in message
    assert "pip install" not in message


def _load_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    def load() -> Any:
        raise CRAWLOSInitializationError("refused")

    monkeypatch.setattr(enterprise_module, "load", load)


def test_refused_construction_leaves_nothing_behind(
    config: CRAWLOSConfig, cleanup_test_databases: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _load_refuses(monkeypatch)
    with pytest.raises(CRAWLOSInitializationError, match="refused"):
        CRAWLOS(config=config, conductor_key="test-key")

    # Neither teardown nor a fresh instance trips over the refused one.
    CRAWLOS.destroy(destroy_registry=True)
    CRAWLOS(config=config)
    CRAWLOS.launch()
    assert CRAWLOS.executor_id == "local"
    CRAWLOS.destroy(destroy_registry=True)


def test_cloud_always_requires_the_package(
    config: CRAWLOSConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    _load_refuses(monkeypatch)
    monkeypatch.setattr(GlobalParams, "crawlos_cloud", True)
    CRAWLOS.destroy(destroy_registry=True)

    # CRAWLOS Cloud always connects to Conductor, whether or not a key is passed in code.
    with pytest.raises(CRAWLOSInitializationError, match="refused"):
        CRAWLOS(config=config)
    CRAWLOS.destroy(destroy_registry=True)
