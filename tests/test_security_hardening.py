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


class _EvilOperatorCall:
    def __reduce__(self) -> Any:
        import operator

        # Pickles as ``_operator.call``; must be blocked under either spelling.
        return (operator.call, (list,))


class _EvilIoOpen:
    def __reduce__(self) -> Any:
        import io

        return (io.open, ("/tmp/crawlos-should-not-exist", "w"))


class _EvilReconstructor:
    def __reduce__(self) -> Any:
        import copyreg

        # Private copyreg helper referenced via vars() for static checkers.
        return (vars(copyreg)["_reconstructor"], (list, object, None))


def _encode(obj: Any) -> str:
    return base64.b64encode(pickle.dumps(obj)).decode("utf-8")


@pytest.mark.parametrize(
    "payload",
    [_Evil(), _EvilOs(), _EvilAttrGetter(), _EvilOperatorCall(), _EvilReconstructor()],
)
def test_default_serializer_rejects_dangerous_pickles(payload: Any) -> None:
    serializer = DefaultSerializer()
    with pytest.raises(pickle.UnpicklingError):
        serializer.deserialize(_encode(payload))


def test_default_serializer_rejects_io_open() -> None:
    serializer = DefaultSerializer()
    with pytest.raises(pickle.UnpicklingError):
        serializer.deserialize(_encode(_EvilIoOpen()))


@pytest.mark.parametrize(
    "payload",
    [
        # Protocol-0 GLOBAL opcode under the Python 2 module alias. The
        # compat mapping in find_class resolves __builtin__ to builtins, so
        # it must go through the same allowlist as "builtins.eval".
        b"c__builtin__\neval\n(S'1 + 1'\ntR.",
        b"c__builtin__\nexec\n(S'x = 1'\ntR.",
        b"cexceptions\neval\n(S'1 + 1'\ntR.",
        # io.open pickles under its C module name "_io" in default protocol;
        # protocol 0 streams can also spell it directly as io or _io.
        b"c_io\nopen\n(S'/tmp/crawlos-should-not-exist'\ntR.",
        b"cio\nopen\n(S'/tmp/crawlos-should-not-exist'\ntR.",
    ],
)
def test_default_serializer_rejects_builtin_alias_payloads(payload: bytes) -> None:
    serializer = DefaultSerializer()
    encoded = base64.b64encode(payload).decode("utf-8")
    with pytest.raises(pickle.UnpicklingError):
        serializer.deserialize(encoded)


def test_default_serializer_accepts_safe_builtin_alias() -> None:
    serializer = DefaultSerializer()
    encoded = base64.b64encode(b"c__builtin__\nlist\n.").decode("utf-8")
    assert serializer.deserialize(encoded) is list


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
