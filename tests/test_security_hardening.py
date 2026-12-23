"""Regression tests for deserialization and subprocess hardening."""

import base64
import pickle
from datetime import datetime, timezone
from typing import Any, List

import pytest

from crawlos._postgres_docker import start_docker_postgres, stop_docker_pg
from crawlos._serialization import DefaultSerializer


class _Evil:
    def __reduce__(self) -> Any:
        return (eval, ("1 + 1",))


class _EvilOs:
    def __reduce__(self) -> Any:
        import os

        return (os.system, ("echo should-not-run",))


class _EvilAttrGetter:
    def __reduce__(self) -> Any:
        import operator

        return (operator.attrgetter, ("__class__",))


def _encode(obj: Any) -> str:
    return base64.b64encode(pickle.dumps(obj)).decode("utf-8")


@pytest.mark.parametrize("payload", [_Evil(), _EvilOs(), _EvilAttrGetter()])
def test_default_serializer_rejects_dangerous_pickles(payload: Any) -> None:
    serializer = DefaultSerializer()
    with pytest.raises(pickle.UnpicklingError):
        serializer.deserialize(_encode(payload))


class Value:
    def __init__(self, n: int) -> None:
        self.n = n

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Value) and self.n == other.n


def test_default_serializer_roundtrips_ordinary_values() -> None:
    serializer = DefaultSerializer()

    data = {
        "value": Value(7),
        "when": datetime(2026, 1, 1, tzinfo=timezone.utc),
        "error": ValueError("boom"),
        "items": [1, 2, 3],
    }
    restored = serializer.deserialize(serializer.serialize(data))
    assert restored["value"] == data["value"]
    assert restored["when"] == data["when"]
    assert restored["items"] == data["items"]
    assert isinstance(restored["error"], ValueError)
    assert str(restored["error"]) == "boom"


def test_docker_helper_never_uses_shell(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: List[Any] = []

    def fake_run(args: Any, **kwargs: Any) -> Any:
        calls.append((args, kwargs))
        if args[:2] == ["docker", "inspect"]:
            return type("R", (), {"returncode": 1, "stdout": ""})()
        if args[:2] == ["docker", "images"]:
            return type("R", (), {"returncode": 0, "stdout": "image-id"})()
        if args[:2] == ["docker", "run"]:
            return type("R", (), {"returncode": 0, "stdout": "container-id"})()
        return type("R", (), {"returncode": 0, "stdout": "{}"})()

    monkeypatch.setattr("crawlos._postgres_docker.subprocess.run", fake_run)
    monkeypatch.setattr(
        "crawlos._postgres_docker.check_db_connectivity", lambda cfg: None
    )
    start_docker_postgres(
        {
            "host": "localhost",
            "port": 5432,
            "password": "a!b@c$d()e*_,/:;=?@ff[]22",
        }
    )
    stop_docker_pg()

    assert calls
    for args, kwargs in calls:
        assert isinstance(args, list)
        assert kwargs.get("shell") is not True
    run_call = next(args for args, _ in calls if args[:2] == ["docker", "run"])
    assert "POSTGRES_PASSWORD=a!b@c$d()e*_,/:;=?@ff[]22" in run_call
