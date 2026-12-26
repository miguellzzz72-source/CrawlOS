from __future__ import annotations

import base64
import inspect
import io
import json
import pickle
import sys
import types
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
from typing import (
    Any,
    Callable,
    Dict,
    FrozenSet,
    List,
    Mapping,
    Optional,
    Tuple,
    TypeAlias,
    TypedDict,
    Union,
    cast,
    get_args,
    get_origin,
    get_type_hints,
)

from dateutil.parser import isoparse

from ._logger import crawlos_logger


class WorkflowInputs(TypedDict):
    args: Tuple[Any, ...]
    kwargs: Dict[str, Any]


# ---------- Canonical JSON value space for use in serialized columns ----------
# Note the absence of datetime/date/etc.
# Canonical Date = RFC 3339 / ISO-8601 UTC string: YYYY-MM-DDTHH:mm:ss(.sss)Z

JsonPrimitive: TypeAlias = None | bool | int | float | str
JsonArray: TypeAlias = List["JsonValue"]
JsonObject: TypeAlias = Dict[str, "JsonValue"]
JsonValue: TypeAlias = JsonPrimitive | JsonObject | JsonArray


# ---------- Workflow args + result ----------
class JsonWorkflowArgs(TypedDict, total=False):
    positionalArgs: JsonArray
    namedArgs: JsonObject


class JsonWorkflowErrorData(TypedDict, total=False):
    """
    Portable error payload to store in DB / exchange across languages.
    """

    name: str  # error name / type
    message: str  # human-readable message
    code: int | str | None  # portable app/code
    data: JsonValue | None  # structured details (retryable, origin, etc.)


@dataclass(eq=False)
class PortableWorkflowError(Exception):
    """
    A Python exception that carries a portable, JSON-serializable payload.

    Mirrors the TS:
      new PortableWorkflowError(message, name, code?, data?)
    """

    message: str
    name: str
    code: int | str | None = None
    data: JsonValue | None = None

    def __str__(self) -> str:
        return self.message


class Serializer(ABC):
    @abstractmethod
    def serialize(self, data: Any) -> str:
        pass

    @abstractmethod
    def deserialize(cls, serialized_data: str) -> Any:
        pass

    def name(self) -> str:
        return "custom_serializer"


# ---------------------------------------------------------------------------
# Safe unpickling
# ---------------------------------------------------------------------------
# Checkpoints are read back from the system database, so a crafted payload must
# not be able to execute code through deserialization. Globals are resolved
# through a default-deny allowlist:
#
#   - builtins: only _SAFE_BUILTINS, plus a restricted getattr used by
#     reconstruction payloads such as zoneinfo.ZoneInfo's.
#   - standard-library modules: only the data-only globals listed in
#     _SAFE_STDLIB_GLOBALS, plus exception classes (so a step that raised, say,
#     sqlite3.IntegrityError still replays as that error).
#   - application and third-party modules: only classes (including exception
#     classes). Checkpoints legitimately carry application data, and data is
#     instances of classes; functions and other callables are refused because
#     they are the gadgets that turn a payload into code (for example a
#     third-party package's ``main`` function).
#
# Private modules (names starting with "_") are always refused. A few Python
# 2-era module names are normalized to their Python 3 homes first.
_MODULE_ALIASES = {
    "__builtin__": "builtins",
    "exceptions": "builtins",
    "copy_reg": "copyreg",
    "cpickle": "pickle",
    # Builtin *functions* in the operator module pickle under their C module
    # name ("_operator.call"), unlike the classes ("operator.attrgetter").
    "_operator": "operator",
    # io.open / io.open_code are C functions whose __module__ is "_io".
    "_io": "io",
    # pickle.UnpicklingError lives in the C module _pickle.
    "_pickle": "pickle",
}

# Data-only globals from the standard library that checkpoints may reference,
# keyed by module name. Modules absent from this mapping are refused for classes
# and functions alike (exceptions are handled separately), so code-execution
# modules (os, subprocess, io, pydoc, _pyrepl, operator, functools, ...) are
# closed by default instead of one gadget at a time.
_SAFE_STDLIB_GLOBALS: Dict[str, FrozenSet[str]] = {
    "array": frozenset({"array", "_array_reconstructor"}),
    "collections": frozenset(
        {"ChainMap", "Counter", "OrderedDict", "defaultdict", "deque"}
    ),
    "copyreg": frozenset({"__newobj__", "__newobj_ex__", "_reconstructor"}),
    "datetime": frozenset({"date", "datetime", "time", "timedelta", "timezone"}),
    "decimal": frozenset({"Decimal"}),
    "fractions": frozenset({"Fraction"}),
    "ipaddress": frozenset(
        {
            "IPv4Address",
            "IPv4Interface",
            "IPv4Network",
            "IPv6Address",
            "IPv6Interface",
            "IPv6Network",
        }
    ),
    "pathlib": frozenset(
        {
            "Path",
            "PosixPath",
            "PurePath",
            "PurePosixPath",
            "PureWindowsPath",
            "WindowsPath",
        }
    ),
    # re.Pattern pickles as re._compile(pattern, flags).
    "re": frozenset({"_compile"}),
    "types": frozenset({"SimpleNamespace"}),
    "uuid": frozenset({"UUID"}),
    "zoneinfo": frozenset({"ZoneInfo"}),
}

# Pure data constructors from builtins permitted to run inside REDUCE. Types
# such as `type` / `staticmethod` / `classmethod` may appear as field values but
# are not callable via REDUCE.
_REDUCE_SAFE_BUILTIN_NAMES = (
    "bool",
    "int",
    "float",
    "complex",
    "bytes",
    "bytearray",
    "str",
    "tuple",
    "list",
    "dict",
    "set",
    "frozenset",
    "slice",
    "range",
    "object",
    "memoryview",
)

_SAFE_BUILTINS = frozenset(
    set(_REDUCE_SAFE_BUILTIN_NAMES)
    | {
        "type",
        "property",
        "staticmethod",
        "classmethod",
        "Exception",
        "BaseException",
        "ArithmeticError",
        "AssertionError",
        "AttributeError",
        "BufferError",
        "EOFError",
        "FloatingPointError",
        "GeneratorExit",
        "ImportError",
        "IndentationError",
        "IndexError",
        "KeyError",
        "KeyboardInterrupt",
        "LookupError",
        "MemoryError",
        "NameError",
        "NotImplementedError",
        "OSError",
        "OverflowError",
        "ReferenceError",
        "RuntimeError",
        "StopIteration",
        "StopAsyncIteration",
        "SyntaxError",
        "SystemError",
        "SystemExit",
        "TabError",
        "TypeError",
        "UnboundLocalError",
        "UnicodeError",
        "UnicodeDecodeError",
        "UnicodeEncodeError",
        "UnicodeTranslateError",
        "ValueError",
        "ZeroDivisionError",
        "Warning",
        "UserWarning",
        "DeprecationWarning",
        "PendingDeprecationWarning",
        "SyntaxWarning",
        "RuntimeWarning",
        "FutureWarning",
        "ImportWarning",
        "UnicodeWarning",
        "BytesWarning",
        "ResourceWarning",
        "IOError",
        "EnvironmentError",
        "BlockingIOError",
        "BrokenPipeError",
        "ChildProcessError",
        "ConnectionError",
        "ConnectionAbortedError",
        "ConnectionRefusedError",
        "ConnectionResetError",
        "FileExistsError",
        "FileNotFoundError",
        "InterruptedError",
        "IsADirectoryError",
        "NotADirectoryError",
        "PermissionError",
        "ProcessLookupError",
        "TimeoutError",
    }
)


def _safe_getattr(obj: Any, name: Any, *default: Any) -> Any:
    """Minimal getattr used only by data reconstruction payloads (ZoneInfo).

    Only non-callable, non-module attributes (no dunder names) may be read, plus
    the exact ``ZoneInfo._unpickle`` reconstruction helper. Returning arbitrary
    methods would hand REDUCE a callable gadget.
    """
    import zoneinfo

    if obj is zoneinfo.ZoneInfo and name == "_unpickle" and not default:
        return getattr(zoneinfo.ZoneInfo, "_unpickle")
    if (
        isinstance(obj, type)
        and name == "ref"
        and not default
        and _is_durable_ref_method(getattr(obj, "ref", None))
    ):
        return getattr(obj, "ref")
    if not isinstance(name, str) or name.startswith("__"):
        raise pickle.UnpicklingError(
            f"Refusing to deserialize getattr for attribute: {name!r}"
        )
    if default:
        value = getattr(obj, name, default[0])
    else:
        value = getattr(obj, name)
    if callable(value) or isinstance(value, types.ModuleType):
        raise pickle.UnpicklingError(
            f"Refusing to deserialize getattr returning a callable for: {name!r}"
        )
    return value


def _validate_data_class(cls: Any) -> None:
    """Validate that ``cls`` may be instantiated during reconstruction."""
    if not isinstance(cls, type):
        raise pickle.UnpicklingError("Refusing non-class object in reconstruction")
    mod = getattr(cls, "__module__", "") or ""
    root = mod.split(".", 1)[0]
    allowed = _SAFE_STDLIB_GLOBALS.get(root)
    if allowed is not None:
        if cls.__name__ in allowed or issubclass(cls, BaseException):
            return
        raise pickle.UnpicklingError(
            f"Refusing reconstruction of non-allowlisted class {mod}.{cls.__name__}"
        )
    if root == "__main__":
        return
    if root.startswith("_") or root in sys.stdlib_module_names:
        raise pickle.UnpicklingError(
            f"Refusing reconstruction of class from module {mod}"
        )


def _safe_newobj(cls: Any, *args: Any) -> Any:
    _validate_data_class(cls)
    try:
        return cls.__new__(cls, *args)
    except Exception as exc:
        raise pickle.UnpicklingError(f"Reconstruction failed: {exc}") from exc


def _safe_newobj_ex(cls: Any, args: Any, kwargs: Any) -> Any:
    _validate_data_class(cls)
    try:
        return cls.__new__(cls, *args, **kwargs)
    except Exception as exc:
        raise pickle.UnpicklingError(f"Reconstruction failed: {exc}") from exc


def _safe_reconstructor(cls: Any, base: Any, state: Any) -> Any:
    _validate_data_class(cls)
    if base is not object and base not in tuple(_allowed_reduce_builtins()):
        raise pickle.UnpicklingError(
            f"Refusing copyreg base class {getattr(base, '__name__', base)!r}"
        )
    try:
        if base is object:
            return object.__new__(cls)
        new = base.__new__
        if new is object.__new__:
            obj = object.__new__(cls)
        else:
            obj = new(cls, state)
        if base.__init__ != object.__init__:
            base.__init__(obj, state)
        return obj
    except Exception as exc:
        raise pickle.UnpicklingError(f"Reconstruction failed: {exc}") from exc


def _allowed_reduce_builtins() -> Tuple[Any, ...]:
    import builtins

    return tuple(getattr(builtins, name) for name in _REDUCE_SAFE_BUILTIN_NAMES)


_COPYREG_SAFE_WRAPPERS: Dict[str, Callable[..., Any]] = {
    "__newobj__": _safe_newobj,
    "__newobj_ex__": _safe_newobj_ex,
    "_reconstructor": _safe_reconstructor,
}


def _build_allowed_reduce_callables() -> FrozenSet[Any]:
    import zoneinfo

    items: set[Any] = set(_allowed_reduce_builtins())
    for module, names in _SAFE_STDLIB_GLOBALS.items():
        if module == "copyreg":
            continue
        mod = __import__(module)
        for name in names:
            items.add(getattr(mod, name))
    items.update(_COPYREG_SAFE_WRAPPERS.values())
    items.add(_safe_getattr)
    items.add(getattr(zoneinfo.ZoneInfo, "_unpickle"))
    return frozenset(items)


_ALLOWED_REDUCE_CALLABLES: Optional[FrozenSet[Any]] = None
_EXTRA_ALLOWED_RECONSTRUCTORS: set[Any] = set()
_REDUCE_SAFE_BUILTINS: FrozenSet[Any] = frozenset(
    getattr(__import__("builtins"), name) for name in _REDUCE_SAFE_BUILTIN_NAMES
)


def register_unpickler_reconstructor(fn: Callable[..., Any]) -> Callable[..., Any]:
    """Register a custom ``__reduce__`` factory callable as trusted by pickle deserialization.

    By default ``DefaultSerializer`` only invokes allowlisted standard-library
    data reconstructors, Enum/exception classes and ``DurableObject.ref``. Custom
    classes whose ``__reduce__`` delegates to their own factory function (or class
    constructor) must register that callable once (for example at module import)
    so unpickling may invoke it. Only callables you trust should be registered:
    unpickled payloads can invoke registered callables with attacker-controlled
    arguments. Returns ``fn`` unchanged so it can be used as a decorator.
    """
    if not callable(fn):
        raise TypeError(f"Reconstructor must be callable, got {type(fn).__name__}")
    _EXTRA_ALLOWED_RECONSTRUCTORS.add(fn)
    return fn


def _is_durable_ref_method(obj: Any) -> bool:
    """True only for the unoverridden ``DurableObject.ref`` classmethod."""
    if not isinstance(obj, types.MethodType) or not isinstance(obj.__self__, type):
        return False
    from ._durable_object import DurableObject

    ref_func: Any = getattr(DurableObject.ref, "__func__", None)
    return issubclass(obj.__self__, DurableObject) and obj.__func__ is ref_func


def _is_allowed_reduce_callable(func: Any) -> bool:
    global _ALLOWED_REDUCE_CALLABLES
    if _ALLOWED_REDUCE_CALLABLES is None:
        _ALLOWED_REDUCE_CALLABLES = _build_allowed_reduce_callables()
    if func in _ALLOWED_REDUCE_CALLABLES or func in _EXTRA_ALLOWED_RECONSTRUCTORS:
        return True
    # Exception and Enum classes only look up/build data instances.
    if isinstance(func, type) and (
        issubclass(func, BaseException) or issubclass(func, Enum)
    ):
        return True
    # DurableObject refs reconstruct via the unoverridden ref() classmethod.
    return _is_durable_ref_method(func)


def _load_pure_unpickler() -> Any:
    """Load stdlib's pure-Python _Unpickler so opcode handlers are overridable.

    ``pickle.Unpickler`` is the C accelerator (``_pickle.Unpickler``), which
    ignores Python-level ``load_reduce``/``dispatch`` overrides. Executing the
    stdlib ``pickle.py`` module namespace in isolation yields its ``_Unpickler``
    class (never overwritten by the C import), so we can gate REDUCE/NEWOBJ.
    """
    import pathlib

    source = pathlib.Path(pickle.__file__).read_text(encoding="utf-8")
    namespace: Dict[str, Any] = {
        "__file__": pickle.__file__,
        "__name__": "crawlos_pure_pickle_stdlib",
    }
    exec(compile(source, str(pickle.__file__), "exec"), namespace)
    return namespace["_Unpickler"]


_PURE_UNPICKLER = _load_pure_unpickler()


class _RestrictedUnpickler(_PURE_UNPICKLER):  # type: ignore[misc,valid-type]
    """Default-deny unpickler with callable-level reduction allowlisting.

    Resolution allowlist (``find_class``):
      - builtins: only ``_SAFE_BUILTINS`` plus restricted ``getattr``.
      - allowlisted stdlib data modules: only names in ``_SAFE_STDLIB_GLOBALS``
        (``copyreg`` helpers resolve to safe wrappers), plus exception classes.
      - application/third-party modules (and ``__main__``): classes only.

    Execution allowlist (``REDUCE``/``NEWOBJ``/``INST``/``OBJ``): only safe data
    constructors, ``copyreg`` safe wrappers and exception classes may be called.
    Allowing a class reference to be resolved is NOT permission to invoke an
    arbitrary constructor from ``REDUCE`` with attacker-controlled arguments.
    """

    def __init__(self, file: Any) -> None:
        super().__init__(file)
        cls = type(self)
        dispatch: dict[int, Any] = dict(getattr(self, "dispatch"))
        dispatch[pickle.REDUCE[0]] = cls.load_reduce
        dispatch[pickle.NEWOBJ[0]] = cls.load_newobj
        dispatch[pickle.NEWOBJ_EX[0]] = cls.load_newobj_ex
        dispatch[pickle.INST[0]] = cls.load_inst
        dispatch[pickle.OBJ[0]] = cls.load_obj
        self.dispatch = dispatch

    def find_class(self, module: str, name: str) -> Any:
        module = _MODULE_ALIASES.get(module, module)
        root = module.split(".", 1)[0]
        if module == "builtins":
            if name == "getattr":
                return _safe_getattr
            if name not in _SAFE_BUILTINS:
                raise pickle.UnpicklingError(
                    f"Refusing to deserialize forbidden builtin: {name}"
                )
            return super().find_class(module, name)
        if module == "copyreg" and name in _COPYREG_SAFE_WRAPPERS:
            return _COPYREG_SAFE_WRAPPERS[name]
        allowed_names = _SAFE_STDLIB_GLOBALS.get(module)
        if allowed_names is not None and name in allowed_names:
            return super().find_class(module, name)
        if root.startswith("_") and root != "__main__":
            raise pickle.UnpicklingError(
                f"Refusing to deserialize global from private module: {module}"
            )
        try:
            obj = super().find_class(module, name)
        except (ImportError, AttributeError) as exc:
            raise pickle.UnpicklingError(
                f"Cannot resolve global: {module}.{name}"
            ) from exc
        # Exceptions are always safe references. Non-stdlib modules (application
        # and third-party packages) may resolve classes and function references
        # as data (e.g. callbacks stored in a schedule context); whether a
        # callable may actually be *invoked* during unpickling is enforced by the
        # REDUCE/NEWOBJ allowlist, not by find_class.
        if isinstance(obj, type) and issubclass(obj, BaseException):
            return obj
        if root == "__main__" or root not in sys.stdlib_module_names:
            return obj
        raise pickle.UnpicklingError(f"Refusing to deserialize global: {module}.{name}")

    def load_reduce(self) -> None:
        stack: Any = self.stack
        args = stack.pop()
        func = stack[-1]
        if not _is_allowed_reduce_callable(func):
            raise pickle.UnpicklingError(
                f"Refusing to invoke non-allowlisted callable in REDUCE: {func!r}"
            )
        try:
            stack[-1] = func(*args)
        except pickle.UnpicklingError:
            raise
        except (TypeError, ValueError) as exc:
            # Stdlib propagates argument errors from the reconstructor (e.g. an
            # exception class with required __init__ args); keep that behaviour.
            raise
        except Exception as exc:
            raise pickle.UnpicklingError(
                f"Error executing allowed reconstructor: {type(exc).__name__}: {exc}"
            ) from exc

    def load_newobj(self) -> None:
        stack: Any = self.stack
        args = stack.pop()
        cls = stack.pop()
        _validate_data_class(cls)
        stack.append(cls.__new__(cls, *args))

    def load_newobj_ex(self) -> None:
        stack: Any = self.stack
        kwargs = stack.pop()
        args = stack.pop()
        cls = stack.pop()
        _validate_data_class(cls)
        stack.append(cls.__new__(cls, *args, **kwargs))

    def load_inst(self) -> None:
        module = self.readline()[:-1].decode("ascii")
        name = self.readline()[:-1].decode("ascii")
        klass = self.find_class(module, name)
        args = self.pop_mark()
        _validate_data_class(klass)
        self._reconstruct(klass, args)

    def load_obj(self) -> None:
        args: Any = self.pop_mark()
        cls = args.pop(0)
        _validate_data_class(cls)
        self._reconstruct(cls, args)

    def _reconstruct(self, cls: Any, args: Any) -> None:
        # Protocol 0/1 INST/OBJ: only data constructors may be called; arbitrary
        # application constructors (side effects in __init__/__new__) are not.
        try:
            if args or not isinstance(cls, type) or hasattr(cls, "__getinitargs__"):
                if cls not in _REDUCE_SAFE_BUILTINS:
                    raise pickle.UnpicklingError(
                        f"Refusing to invoke non-allowlisted constructor: {cls!r}"
                    )
                value = cls(*args)
            else:
                new = cls.__new__
                value = new(cls)  # type: ignore[call-overload]
        except pickle.UnpicklingError:
            raise
        except Exception as exc:
            raise pickle.UnpicklingError(
                f"Reconstruction failed: {type(exc).__name__}: {exc}"
            ) from exc
        self.append(value)


class DefaultSerializer(Serializer):
    def serialize(self, data: Any) -> str:
        try:
            pickled_data: bytes = pickle.dumps(data)
            encoded_data: str = base64.b64encode(pickled_data).decode("utf-8")
            return encoded_data
        except Exception as e:
            crawlos_logger.error(f"Error serializing object: {data}", exc_info=e)
            raise

    def deserialize(cls, serialized_data: str) -> Any:
        pickled_data: bytes = base64.b64decode(serialized_data)
        return _RestrictedUnpickler(io.BytesIO(pickled_data)).load()

    def name(self) -> str:
        return "py_pickle"


############# Portable JSON ###################


# ---------- Portable JSON conversions ----------
def _to_rfc3339_utc(dt: datetime) -> str:
    """
    Canonical timestamp string: UTC RFC3339.
    - Always emits Z, with milliseconds when present.
    """
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)

    # Python emits "+00:00"; canonicalize to "Z".
    s = dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    return s


def _portableify(value: Any) -> JsonValue:
    """
    Convert common Python objects into plain JSON-serializable structures
    """
    if value is None or isinstance(value, (bool, int, float, str)):
        return value

    if isinstance(value, datetime):
        return _to_rfc3339_utc(value)

    if isinstance(value, date):
        return value.isoformat()

    if isinstance(value, Decimal):
        return format(value, "f")

    if isinstance(value, (list, tuple)):
        return [_portableify(v) for v in value]

    if isinstance(value, set):
        return [_portableify(v) for v in value]

    if isinstance(value, Mapping):
        out: dict[str, JsonValue] = {}
        for k, v in value.items():
            if not isinstance(k, str):
                raise TypeError(
                    "Attempt to do portable JSON serialization of a map with non-string keys"
                )
            out[k] = _portableify(v)
        return out

    raise TypeError(
        f"Object of type {type(value).__name__} is not portable JSON serializable"
    )


# ---------- CRAWLOS Portable JSON serializer ----------
class CRAWLOSPortableJSONSerializer(Serializer):
    """
    CRAWLOS Portable JSON serializer:
      - parse: json.loads
      - stringify: portableify + json.dumps
    """

    def name(self) -> str:
        return "portable_json"

    def deserialize(self, text: str | None) -> Any:
        return None if text is None else json.loads(text)

    def serialize(self, value: Any) -> str:
        portable = _portableify(value)
        # separators -> compact encoding like JS default-ish
        return json.dumps(portable, separators=(",", ":"), ensure_ascii=False)


CRAWLOSPortableJSON: Serializer = CRAWLOSPortableJSONSerializer()
CRAWLOSDefaultSerializer: Serializer = DefaultSerializer()


class WorkflowSerializationFormat(str, Enum):
    PORTABLE = "portable"
    NATIVE = "native"
    DEFAULT = None


def serialization_for_type(
    serialization_type: Optional[WorkflowSerializationFormat], serializer: Serializer
) -> str:
    if serialization_type == WorkflowSerializationFormat.PORTABLE:
        return CRAWLOSPortableJSON.name()
    if serialization_type == WorkflowSerializationFormat.NATIVE:
        return CRAWLOSDefaultSerializer.name()
    return serializer.name()


def serialize_value(
    value: Optional[Any],
    serialization_type: Optional[WorkflowSerializationFormat],
    serializer: Serializer,
) -> tuple[Optional[str], str]:
    return serialize_value_as(
        value, serialization_for_type(serialization_type, serializer), serializer
    )


def serialize_value_as(
    value: Optional[Any],
    serialization: Optional[str],
    serializer: Serializer,
) -> tuple[Optional[str], str]:
    if serialization == CRAWLOSPortableJSON.name():
        return CRAWLOSPortableJSON.serialize(value), CRAWLOSPortableJSON.name()
    if serialization == CRAWLOSDefaultSerializer.name():
        return (
            CRAWLOSDefaultSerializer.serialize(value),
            CRAWLOSDefaultSerializer.name(),
        )
    if serialization is not None and serialization != serializer.name():
        raise TypeError(f"Serialization {serialization} is not available")
    return serializer.serialize(value), serializer.name()


def deserialize_value(
    serialized_value: Optional[str],
    serialization: Optional[str],
    serializer: Serializer,
) -> Optional[Any]:
    if serialized_value is None:
        return None
    if serialization == CRAWLOSPortableJSON.name():
        return CRAWLOSPortableJSON.deserialize(serialized_value)
    if serialization == CRAWLOSDefaultSerializer.name():
        return CRAWLOSDefaultSerializer.deserialize(serialized_value)
    if serialization is not None and serialization != serializer.name():
        raise TypeError(f"Serialization {serialization} is not available")
    return serializer.deserialize(serialized_value)


def serialize_args(
    args: Tuple[Any, ...],
    kwargs: Dict[str, Any],
    serialization_type: Optional[WorkflowSerializationFormat],
    serializer: Serializer,
) -> tuple[str, str]:
    serialization = serialization_for_type(serialization_type, serializer)
    if serialization == CRAWLOSPortableJSON.name():
        a: JsonWorkflowArgs = {"namedArgs": kwargs, "positionalArgs": list(args)}
        serval = CRAWLOSPortableJSON.serialize(a)
        return serval, CRAWLOSPortableJSON.name()
    i: WorkflowInputs = {"args": args, "kwargs": kwargs}
    if serialization == CRAWLOSDefaultSerializer.name():
        return CRAWLOSDefaultSerializer.serialize(i), CRAWLOSDefaultSerializer.name()
    if serialization is not None and serialization != serializer.name():
        raise TypeError(f"Serialization {serialization} is not available")
    return serializer.serialize(i), serializer.name()


def deserialize_args(
    serialized_value: str, serialization: Optional[str], serializer: Serializer
) -> WorkflowInputs:
    if serialized_value is None:
        return None
    if serialization == CRAWLOSPortableJSON.name():
        args: JsonWorkflowArgs = CRAWLOSPortableJSON.deserialize(serialized_value)
        if (not "positionalArgs" in args) or args["positionalArgs"] is None:
            args["positionalArgs"] = []
        if (not "namedArgs" in args) or args["namedArgs"] is None:
            args["namedArgs"] = {}
        return {"args": tuple(args["positionalArgs"]), "kwargs": args["namedArgs"]}
    if serialization == CRAWLOSDefaultSerializer.name():
        return cast(
            WorkflowInputs, CRAWLOSDefaultSerializer.deserialize(serialized_value)
        )
    if serialization is not None and serialization != serializer.name():
        raise TypeError(f"Serialization {serialization} is not available")
    return cast(WorkflowInputs, serializer.deserialize(serialized_value))


_PORTABLE_COERCIBLE_TYPES = (datetime, date, Decimal)


def _portable_coercion_targets(hint: Any) -> List[Any]:
    """Types a portable JSON string argument should be restored to for this hint.

    ``Optional[X]`` and ``X | None`` are unwrapped. A union that also accepts
    ``str`` is left alone, since the string may be the intended value.
    """
    if get_origin(hint) in (Union, types.UnionType):
        members = [arg for arg in get_args(hint) if arg is not type(None)]
    else:
        members = [hint]
    if str in members:
        return []
    return [t for t in _PORTABLE_COERCIBLE_TYPES if t in members]


def coerce_portable_args_to_hints(
    wf_func: Callable[..., Any],
    inputs: WorkflowInputs,
) -> WorkflowInputs:
    """Type-coerce arguments whose type is lost to portable JSON serialization.

    Supports datetime, date and Decimal, also when the hint is Optional or a
    union with None (``Optional[datetime]``, ``datetime | None``).
    """
    from ._registrations import CRAWLOSFuncType, get_func_info

    def coerce(value: Any, hint: Any) -> Any:
        if not isinstance(value, str):
            return value
        for target in _portable_coercion_targets(hint):
            try:
                if target is datetime:
                    return isoparse(value)
                if target is date:
                    return isoparse(value).date()
                if target is Decimal:
                    return Decimal(value)
            except (ValueError, OverflowError, TypeError, InvalidOperation):
                continue
        return value

    try:
        hints = get_type_hints(wf_func)
    except Exception:
        hints = getattr(wf_func, "__annotations__", {})
    if not hints:
        return inputs
    try:
        params = list(inspect.signature(wf_func).parameters.values())
    except (TypeError, ValueError):
        return inputs
    # Drop the leading self/cls parameter for class/instance methods, whose stored
    # arguments don't include the bound class argument.
    fi = get_func_info(wf_func)
    if fi is not None and fi.func_type in (
        CRAWLOSFuncType.Class,
        CRAWLOSFuncType.Instance,
    ):
        params = params[1:]

    try:
        bound = inspect.Signature(params).bind_partial(
            *inputs["args"], **inputs["kwargs"]
        )
    except TypeError:
        return inputs
    for name, value in bound.arguments.items():
        hint = hints.get(name)
        kind = bound.signature.parameters[name].kind
        if kind == inspect.Parameter.VAR_POSITIONAL:
            bound.arguments[name] = tuple(coerce(item, hint) for item in value)
        elif kind == inspect.Parameter.VAR_KEYWORD:
            bound.arguments[name] = {
                key: coerce(item, hint) for key, item in value.items()
            }
        else:
            bound.arguments[name] = coerce(value, hint)
    return {"args": bound.args, "kwargs": bound.kwargs}


def _safe_str(x: Any) -> str:
    try:
        return str(x)
    except Exception:
        try:
            return repr(x)
        except Exception:
            return "<unprintable>"


def _extract_code(err: Any) -> int | str | None:
    """
    Best-effort extraction of an app-specific error code.
    """
    for attr in ("code", "error_code", "errno", "status", "status_code"):
        try:
            v = getattr(err, attr)
        except Exception:
            continue
        if isinstance(v, (int, str)) or v is None:
            return v

    return None


def exception_to_workflow_error_data(
    err: Any,
) -> JsonWorkflowErrorData:
    """
    Best-effort conversion of an arbitrary exception/error-like object into JsonWorkflowErrorData.

    - name: class/type name if possible, else "Error"
    - message: str(err) best effort
    - code: tries common attributes (code/error_code/errno/status/status_code) + args heuristics
    - data: optional structured extras (cause/context/origin/traceback) converted to JSON-ish values
    """
    try:
        name = type(err).__name__
    except Exception:
        name = "Error"

    message = _safe_str(err)

    code = _extract_code(err)

    out: JsonWorkflowErrorData = {"name": name, "message": message}

    out["code"] = code

    for attr in ("data", "details", "payload", "extra", "meta", "metadata"):
        try:
            v = getattr(err, attr)
        except Exception:
            continue
        if callable(v):
            continue
        try:
            # Only include the attribute if it is portably serializable; otherwise
            # fall back to a string so serializing the error can never itself fail
            # (which would prevent the workflow's error from being recorded at all).
            out["data"] = _portableify(v)
        except Exception:
            out["data"] = _safe_str(v)
        break

    return out


def serialize_exception(
    value: Exception,
    serialization: Optional[str],
    serializer: Serializer,
) -> tuple[str, str]:
    if serialization is None:
        serialization = serializer.name()

    if serialization == CRAWLOSPortableJSON.name():
        return (
            CRAWLOSPortableJSON.serialize(exception_to_workflow_error_data(value)),
            CRAWLOSPortableJSON.name(),
        )
    if serialization == CRAWLOSDefaultSerializer.name():
        return (
            CRAWLOSDefaultSerializer.serialize(value),
            CRAWLOSDefaultSerializer.name(),
        )
    if serialization is not None and serialization != serializer.name():
        raise TypeError(f"Serialization {serialization} is not available")
    return serializer.serialize(value), serializer.name()


def deserialize_exception(
    serialized_value: str, serialization: Optional[str], serializer: Serializer
) -> Exception:
    if serialization is None:
        serialization = serializer.name()

    if serialized_value is None:
        return None
    if serialization == CRAWLOSPortableJSON.name():
        errdata: JsonWorkflowErrorData = CRAWLOSPortableJSON.deserialize(
            serialized_value
        )
        return PortableWorkflowError(
            errdata["message"],
            errdata["name"],
            errdata.get("code"),
            errdata.get("data"),
        )
    if serialization == CRAWLOSDefaultSerializer.name():
        return cast(Exception, CRAWLOSDefaultSerializer.deserialize(serialized_value))
    if serialization is not None and serialization != serializer.name():
        raise TypeError(f"Serialization {serialization} is not available")
    return cast(Exception, serializer.deserialize(serialized_value))


def safe_deserialize(
    serializer: Serializer,
    serialization: Optional[str],
    workflow_id: str,
    *,
    serialized_input: Optional[str],
    serialized_output: Optional[str],
    serialized_exception: Optional[str],
) -> tuple[Optional[WorkflowInputs], Optional[Any], Optional[Exception]]:
    """
    This function safely deserializes a workflow's recorded input and output/exception.
    If any of them is not deserializable, it logs a warning and returns a string instead of throwing an exception.

    This function is used in workflow introspection methods (get_workflows and get_queued_workflow)
    to ensure errors related to nondeserializable objects are observable.
    """
    input: Optional[WorkflowInputs]
    try:
        input = (
            deserialize_args(serialized_input, serialization, serializer)
            if serialized_input is not None
            else None
        )
    except Exception as e:
        crawlos_logger.warning(
            f"Warning: input object could not be deserialized for workflow {workflow_id}, returning as string: {e}"
        )
        input = serialized_input  # type: ignore
    output: Optional[Any]
    try:
        output = (
            deserialize_value(serialized_output, serialization, serializer)
            if serialized_output is not None
            else None
        )
    except Exception as e:
        crawlos_logger.warning(
            f"Warning: output object could not be deserialized for workflow {workflow_id}, returning as string: {e}"
        )
        output = serialized_output
    exception: Optional[Exception]
    try:
        exception = (
            deserialize_exception(serialized_exception, serialization, serializer)
            if serialized_exception is not None
            else None
        )
    except Exception as e:
        crawlos_logger.warning(
            f"Warning: exception object could not be deserialized for workflow {workflow_id}, returning as string: {e}"
        )
        exception = serialized_exception  # type: ignore
    return input, output, exception


def safe_deserialize_schedule_context(
    serializer: Serializer,
    schedule_name: str,
    *,
    serialized_context: str,
) -> Any:
    """
    This function safely deserializes a schedule's recorded context.
    If it is not deserializable, it logs a warning and returns a string instead of throwing an exception.

    This function is used in schedule introspection methods (list_schedules and get_schedule)
    to ensure errors related to nondeserializable objects are observable.
    """
    try:
        return serializer.deserialize(serialized_context)
    except Exception as e:
        crawlos_logger.warning(
            f"Warning: context object could not be deserialized for schedule {schedule_name}, returning as string: {e}"
        )
        return serialized_context
