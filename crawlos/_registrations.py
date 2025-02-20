import inspect
from dataclasses import dataclass
from enum import Enum
from types import FunctionType
from typing import Any, Callable, List, Literal, Optional, Tuple, Type, cast

DEFAULT_MAX_RECOVERY_ATTEMPTS = 50


def get_crawlos_func_name(f: Any) -> str:
    if hasattr(f, "crawlos_function_name"):
        return str(getattr(f, "crawlos_function_name"))
    if hasattr(f, "__qualname__"):
        return str(getattr(f, "__qualname__"))
    return "<unknown>"


def set_crawlos_func_name(f: Any, name: str) -> None:
    setattr(f, "crawlos_function_name", name)


TempWorkflowType = Literal["transaction", "step", "send", None]


def get_temp_workflow_type(f: Any) -> TempWorkflowType:
    if hasattr(f, "crawlos_temp_workflow_type"):
        return cast(TempWorkflowType, str(getattr(f, "crawlos_temp_workflow_type")))
    return None


def set_temp_workflow_type(f: Any, name: TempWorkflowType) -> None:
    setattr(f, "crawlos_temp_workflow_type", name)


@dataclass
class CRAWLOSClassInfo:
    def_required_roles: Optional[List[str]] = None


class CRAWLOSFuncType(Enum):
    Unknown = 0
    Bare = 1
    Static = 2
    Class = 3
    Instance = 4


@dataclass
class CRAWLOSFuncInfo:
    class_info: Optional[CRAWLOSClassInfo] = None
    func_type: CRAWLOSFuncType = CRAWLOSFuncType.Unknown
    required_roles: Optional[List[str]] = None
    max_recovery_attempts: int = DEFAULT_MAX_RECOVERY_ATTEMPTS


def get_or_create_class_info(cls: Type[Any]) -> CRAWLOSClassInfo:
    if hasattr(cls, "crawlos_class_decorator_info"):
        ci: CRAWLOSClassInfo = getattr(cls, "crawlos_class_decorator_info")
        return ci
    ci = CRAWLOSClassInfo()
    setattr(cls, "crawlos_class_decorator_info", ci)

    # Tell all CRAWLOS functions about this
    for name, attribute in cls.__dict__.items():
        # Check if the attribute is a function or method
        if isinstance(attribute, (FunctionType, staticmethod, classmethod)):
            dbft = CRAWLOSFuncType.Unknown
            if isinstance(attribute, staticmethod):
                attribute = attribute.__func__
                dbft = CRAWLOSFuncType.Static
            elif isinstance(attribute, classmethod):
                attribute = attribute.__func__
                dbft = CRAWLOSFuncType.Class
            elif isinstance(attribute, FunctionType):
                dbft = CRAWLOSFuncType.Instance

            # Walk down the __wrapped__ chain
            wrapped = attribute
            while True:
                # Annotate based on the type
                if hasattr(wrapped, "crawlos_func_decorator_info"):
                    fi: CRAWLOSFuncInfo = getattr(wrapped, "crawlos_func_decorator_info")
                    fi.class_info = ci
                    fi.func_type = dbft

                if not hasattr(wrapped, "__wrapped__"):
                    break
                wrapped = wrapped.__wrapped__

    return ci


def get_func_info(func: Callable[..., Any]) -> Optional[CRAWLOSFuncInfo]:
    while True:
        if hasattr(func, "crawlos_func_decorator_info"):
            fi: CRAWLOSFuncInfo = getattr(func, "crawlos_func_decorator_info")
            return fi
        if not hasattr(func, "__wrapped__"):
            break
        func = func.__wrapped__
    return None


def get_or_create_func_info(func: Callable[..., Any]) -> CRAWLOSFuncInfo:
    fi = get_func_info(func)
    if fi is not None:
        return fi

    fi = CRAWLOSFuncInfo()
    setattr(func, "crawlos_func_decorator_info", fi)
    return fi


def set_func_info(func: Callable[..., Any], fi: CRAWLOSFuncInfo) -> None:
    setattr(func, "crawlos_func_decorator_info", fi)


def get_class_info(cls: Type[Any]) -> Optional[CRAWLOSClassInfo]:
    if hasattr(cls, "crawlos_class_decorator_info"):
        ci: CRAWLOSClassInfo = getattr(cls, "crawlos_class_decorator_info")
        return ci
    return None


def get_class_info_for_func(fi: Optional[CRAWLOSFuncInfo]) -> Optional[CRAWLOSClassInfo]:
    if fi and fi.class_info:
        return fi.class_info

    # Bare function or function on something else
    return None


def get_config_name(
    fi: Optional[CRAWLOSFuncInfo], func: Callable[..., Any], args: Tuple[Any, ...]
) -> Optional[str]:
    if fi and fi.func_type != CRAWLOSFuncType.Unknown and len(args) > 0:
        if fi.func_type == CRAWLOSFuncType.Instance:
            first_arg = args[0]
            if hasattr(first_arg, "config_name"):
                iname: str = getattr(first_arg, "config_name")
                return str(iname)
            else:
                raise Exception(
                    "Function target appears to be a class instance, but does not have `config_name` set"
                )
        return None

    # Check for improperly-registered functions
    if len(args) > 0:
        first_arg = args[0]
        if isinstance(first_arg, type):
            raise Exception(
                "Function target appears to be a class, but is not properly registered"
            )
        else:
            # Check if the function signature has "self" as the first parameter name
            #   This is not 100% reliable but it is better than nothing for detecting footguns
            sig = inspect.signature(func)
            parameters = list(sig.parameters.values())
            if parameters and parameters[0].name == "self":
                raise Exception(
                    "Function target appears to be a class instance, but is not properly registered"
                )

    # Bare function or function on something else
    return None


def get_crawlos_class_name(
    fi: Optional[CRAWLOSFuncInfo], func: Callable[..., Any], args: Tuple[Any, ...]
) -> Optional[str]:
    if fi and fi.func_type != CRAWLOSFuncType.Unknown and len(args) > 0:
        if fi.func_type == CRAWLOSFuncType.Instance:
            first_arg = args[0]
            return str(first_arg.__class__.__name__)
        if fi.func_type == CRAWLOSFuncType.Class:
            first_arg = args[0]
            return str(first_arg.__name__)
        return None

    # Check for improperly-registered functions
    if len(args) > 0:
        first_arg = args[0]
        if isinstance(first_arg, type):
            raise Exception(
                "Function target appears to be a class, but is not properly registered"
            )
        else:
            # Check if the function signature has "self" as the first parameter name
            #   This is not 100% reliable but it is better than nothing for detecting footguns
            sig = inspect.signature(func)
            parameters = list(sig.parameters.values())
            if parameters and parameters[0].name == "self":
                raise Exception(
                    "Function target appears to be a class instance, but is not properly registered"
                )

    # Bare function or function on something else
    return None
