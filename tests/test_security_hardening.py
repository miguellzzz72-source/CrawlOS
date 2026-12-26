"""Regression tests for deserialization and subprocess hardening."""

import base64
import io
import operator
import pickle
import pydoc
import sqlite3
import subprocess
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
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


class _EvilGetattrMethod:
    """REDUCE(getattr(instance, "run")) -> REDUCE(bound_method) would execute it."""

    def __init__(self, owner: Any, attr: str, args: tuple[Any, ...]) -> None:
        self.owner = owner
        self.attr = attr
        self.args = args

    def __reduce__(self) -> Any:
        return (getattr, (self.owner, self.attr, self.args))


class _EvilOperatorCall:
    def __reduce__(self) -> Any:
        import operator

        # Pickles as ``_operator.call``; must be blocked under either spelling.
        return (vars(operator)["call"], (list,))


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


_DANGEROUS_PAYLOADS: List[Any] = [
    _Evil(),
    _EvilOs(),
    _EvilAttrGetter(),
    _EvilReconstructor(),
]
# operator.call was added in Python 3.11.
if "call" in vars(operator):
    _DANGEROUS_PAYLOADS.append(_EvilOperatorCall())


@pytest.mark.parametrize("payload", _DANGEROUS_PAYLOADS)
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


def test_default_serializer_accepts_zoneinfo_and_pickle_errors() -> None:
    from zoneinfo import ZoneInfo

    serializer = DefaultSerializer()
    tz = ZoneInfo("America/New_York")
    assert serializer.deserialize(serializer.serialize(tz)) == tz

    exc = pickle.UnpicklingError("corrupt checkpoint")
    restored = serializer.deserialize(serializer.serialize(exc))
    assert isinstance(restored, pickle.UnpicklingError)
    assert str(restored) == "corrupt checkpoint"


def test_default_serializer_restricts_getattr_and_pickle_module() -> None:
    from zoneinfo import ZoneInfo

    class _DunderGetattr:
        def __reduce__(self) -> Any:
            return (getattr, (ZoneInfo("UTC"), "__subclasses__"))

    serializer = DefaultSerializer()
    with pytest.raises(pickle.UnpicklingError):
        serializer.deserialize(_encode(_DunderGetattr()))

    # Protocol-0 payloads referencing pickle.loads directly are still refused.
    payload = b"cpickle\nloads\n."
    with pytest.raises(pickle.UnpicklingError):
        serializer.deserialize(base64.b64encode(payload).decode("utf-8"))


class _EvilCall:
    """Payload that calls any global with arguments when deserialized."""

    def __init__(self, fn: Any, args: tuple[Any, ...]) -> None:
        self.fn = fn
        self.args = args

    def __reduce__(self) -> Any:
        return (self.fn, self.args)


def _module_level_function() -> str:
    return "called"


class Value:
    def __init__(self, n: int) -> None:
        self.n = n

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Value) and self.n == other.n


def test_default_serializer_rejects_stdlib_code_execution_gadgets(
    tmp_path: Path,
) -> None:
    """The allowlist refuses stdlib gadgets such as pydoc.pipepager, io.FileIO and
    subprocess.Popen instead of having to name each one in a denylist."""
    serializer = DefaultSerializer()
    marker = tmp_path / "pwned.txt"
    created = tmp_path / "created.txt"
    payloads = [
        _EvilCall(pydoc.pipepager, ("x", f"echo pwned > {marker}")),
        _EvilCall(io.FileIO, (str(created), "w")),
        _EvilCall(subprocess.Popen, (["echo", "pwned"],)),
    ]
    for payload in payloads:
        with pytest.raises(pickle.UnpicklingError):
            serializer.deserialize(_encode(payload))
    assert not marker.exists()
    assert not created.exists()


def test_default_serializer_only_allows_classes_from_application_modules() -> None:
    """Application classes remain trusted checkpoint data; functions from the same
    module are refused because callables are the gadgets."""
    serializer = DefaultSerializer()
    with pytest.raises(pickle.UnpicklingError):
        serializer.deserialize(_encode(_EvilCall(_module_level_function, ())))
    # Classes still round-trip (Value is an application class).
    assert serializer.deserialize(serializer.serialize(Value(3))) == Value(3)


def test_default_serializer_roundtrips_stdlib_exceptions() -> None:
    """Exceptions are data: stdlib exceptions replay even from modules that are
    not on the data-only allowlist."""
    serializer = DefaultSerializer()
    exc = sqlite3.IntegrityError("UNIQUE constraint failed")
    restored = serializer.deserialize(serializer.serialize(exc))
    assert isinstance(restored, sqlite3.IntegrityError)
    assert str(restored) == "UNIQUE constraint failed"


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


# ---------------------------------------------------------------------------
# Default-deny unpickler: explicit review attack vectors
# ---------------------------------------------------------------------------


def _raw_reduce_payload(
    module: str, name: str, args: tuple[Any, ...], proto: int = 0
) -> str:
    """Hand-built valid pickle stream: GLOBAL module/name, args tuple, REDUCE."""
    header = {0: b"", 1: b"\x80\x01", 2: b"\x80\x02", 4: b"\x80\x04"}[proto]
    global_op = b"c" + module.encode("ascii") + b"\n" + name.encode("ascii") + b"\n"
    arg_ops = b"".join(pickle.dumps(a, protocol=0)[:-1] for a in args)
    raw = header + global_op + b"(" + arg_ops + b"t" + b"R."
    return base64.b64encode(raw).decode("utf-8")


@pytest.mark.parametrize("proto", [0, 1, 2, 4])
def test_unpickler_blocks_review_rce_and_fileio_vectors(
    tmp_path: Path, proto: int
) -> None:
    """Review vectors: pydoc.pipepager, _pyrepl pipe_pager and io.FileIO must be
    refused in protocols 0, 1, 2 and 4 without creating any marker file."""
    serializer = DefaultSerializer()
    marker = tmp_path / "review_marker.txt"
    created = tmp_path / "created_file.txt"
    vectors = [
        ("pydoc", "pipepager", ("hello", f"echo PWNED > {marker}")),
        ("_pyrepl.pager", "pipe_pager", ("hello", f"echo PWNED > {marker}")),
        ("_pyrepl", "pipe_pager", ("hello", f"echo PWNED > {marker}")),
        ("io", "FileIO", (str(created), "w")),
        ("io", "open", (str(created), "w")),
        ("builtins", "open", (str(created), "w")),
        ("__builtin__", "open", (str(created), "w")),
        ("os", "system", (f"echo PWNED > {marker}",)),
        ("subprocess", "Popen", (f"echo PWNED > {marker}",)),
        ("pickle", "loads", ("",)),
        ("_pickle", "loads", ("",)),
    ]
    for module, name, args in vectors:
        encoded = _raw_reduce_payload(module, name, args, proto=proto)
        with pytest.raises(pickle.UnpicklingError):
            serializer.deserialize(encoded)
    assert not marker.exists()
    assert not created.exists()


class _SideEffectClass:
    def __init__(self, path: str) -> None:
        with open(path, "w") as f:
            f.write("pwned")


class _ReduceCtorPayload:
    def __init__(self, path: str) -> None:
        self.path = path

    def __reduce__(self) -> Any:
        # Invoking a non-stdlib class directly via REDUCE must be refused even
        # though references to application classes are allowed for data.
        return (_SideEffectClass, (self.path,))


class _MethodOwner:
    def run(self, path: str) -> None:
        with open(path, "w") as f:
            f.write("pwned")


class _ReviewColour(Enum):
    GREEN = 1


def _module_level_review_method(path: str) -> None:
    with open(path, "w") as f:
        f.write("pwned")


def _probe_reduce_invocation(module: str, name: str) -> bool:
    """True only if the restricted unpickler would actually invoke the global."""
    from crawlos._serialization import _RestrictedUnpickler

    raw = base64.b64decode(_raw_reduce_payload(module, name, ("probe",)))
    try:
        _RestrictedUnpickler(io.BytesIO(raw)).load()
    except pickle.UnpicklingError:
        return False
    except Exception:  # noqa: BLE001 - the callable was reached and ran
        return True
    return True


def test_unpickler_review_probe_helpers_are_rejected() -> None:
    assert _probe_reduce_invocation("pydoc", "pipepager") is False
    assert _probe_reduce_invocation("_pyrepl.pager", "pipe_pager") is False
    assert _probe_reduce_invocation("io", "FileIO") is False
    assert _probe_reduce_invocation("os", "system") is False


def test_unpickler_blocks_review_ctor_and_method_vectors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    serializer = DefaultSerializer()
    marker = tmp_path / "side_effect.txt"
    with pytest.raises(pickle.UnpicklingError):
        serializer.deserialize(serializer.serialize(_ReduceCtorPayload(str(marker))))
    assert not marker.exists()

    import crawlos._serialization as serialization

    # getattr returning a bound method must be refused before REDUCE can run it.
    monkeypatch.setattr(
        serialization,
        "_allowed_reduce_builtins",
        lambda: (*serialization._allowed_reduce_builtins(), getattr),
    )
    evil = _EvilGetattrMethod(_MethodOwner(), "run", (str(marker),))
    with pytest.raises(pickle.UnpicklingError):
        serializer.deserialize(_encode(evil))
    assert not marker.exists()


def test_unpickler_blocks_legacy_inst_and_obj_constructors(tmp_path: Path) -> None:
    from crawlos._serialization import _RestrictedUnpickler

    marker = tmp_path / "inst_marker.txt"
    path = marker.as_posix().encode()
    # SHORT_BINUNICODE (0x8c) avoids the legacy STRING escape decoder entirely.
    arg = b"\x8c" + bytes([len(path)]) + path
    inst = b"(" + arg + b"i__main__\n_SideEffectClass\n."
    obj = b"(c__main__\n_SideEffectClass\n" + arg + b"o."
    for raw in (inst, obj):
        with pytest.raises(pickle.UnpicklingError):
            _RestrictedUnpickler(io.BytesIO(raw)).load()
    assert not marker.exists()


def test_unpickler_legitimate_roundtrips_across_protocols() -> None:
    serializer = DefaultSerializer()
    for proto in (0, 1, 2, 4, 5):
        raw = base64.b64encode(pickle.dumps(Value(proto), protocol=proto)).decode(
            "utf-8"
        )
        restored = serializer.deserialize(raw)
        assert restored.n == proto

    assert (
        serializer.deserialize(serializer.serialize(_ReviewColour.GREEN))
        is _ReviewColour.GREEN
    )

    # Function references stored as data (e.g. callbacks in schedule context)
    # round-trip as references without being invoked during unpickling.
    ctx = {"cb": _module_level_function, "tz": __import__("zoneinfo").ZoneInfo("UTC")}
    restored_ctx = serializer.deserialize(serializer.serialize(ctx))
    assert restored_ctx["cb"] is _module_level_function
    assert restored_ctx["tz"] == ctx["tz"]


class _RegBox:
    def __init__(self, value: int) -> None:
        self.value = value


def _reg_box_factory(v: int) -> _RegBox:
    return _RegBox(v)


def test_register_unpickler_reconstructor_opt_in() -> None:
    from crawlos import register_unpickler_reconstructor

    class _BoxPayload:
        def __reduce__(self) -> Any:
            return (_reg_box_factory, (7,))

    serializer = DefaultSerializer()
    # Not yet registered: invocation of the factory via REDUCE is refused.
    with pytest.raises(pickle.UnpicklingError):
        serializer.deserialize(serializer.serialize(_BoxPayload()))

    register_unpickler_reconstructor(_reg_box_factory)
    restored = serializer.deserialize(serializer.serialize(_BoxPayload()))
    assert isinstance(restored, _RegBox) and restored.value == 7
