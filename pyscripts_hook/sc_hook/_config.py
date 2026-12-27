"""Service configuration. No dependencies on Ray or the control plane."""

from __future__ import annotations

import inspect
import json
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any

SDK_VERSION = "0.2.3"
CAPABILITIES = frozenset(
    {"hook", "remote_call", "config", "multi_config", "service_call", "endpoint_timeout"}
)
SINGLE_CONFIG_PROTOCOL = 1
CONFIG_PROTOCOL = 2
MAX_FIELDS = 100
MAX_NAME = 128
MAX_STRING = 4096
MAX_BYTES = 64 * 1024
MAX_INTEGER = (1 << 53) - 1


class ConfigContextError(RuntimeError):
    """A script tried to access configuration outside its own invocation."""


class ConfigValueError(ValueError):
    def __init__(self, errors: dict[str, str]):
        self.errors = errors
        super().__init__(", ".join(f"{key}: {msg}" for key, msg in errors.items()))


def check_schema(schema: Mapping[str, str]) -> None:
    if not 1 <= len(schema) <= MAX_FIELDS:
        raise ValueError(f"config must have 1 to {MAX_FIELDS} fields")
    for name, kind in schema.items():
        if not name.isidentifier() or name.startswith("_") or len(name) > MAX_NAME:
            raise ValueError(f"invalid config field name: {name}")
        if kind not in ("str", "int"):
            raise ValueError(f"config field {name} must be str or int")


def check_values(
    schema: Mapping[str, str], values: Mapping[str, Any], *, partial: bool = False
) -> int:
    """Validate exact types and compute the canonical UTF-8 wire size."""
    errors = {name: "unknown field" for name in values if name not in schema}
    for name, kind in schema.items():
        if name not in values:
            if not partial:
                errors[name] = "required"
            continue
        value = values[name]
        if kind == "str":
            if type(value) is not str or len(value) > MAX_STRING or "\x00" in value:
                errors[name] = f"expected str up to {MAX_STRING} characters without NUL"
        elif kind != "int" or type(value) is not int or abs(value) > MAX_INTEGER:
            errors[name] = f"expected int between {-MAX_INTEGER} and {MAX_INTEGER}"
    if errors:
        raise ConfigValueError(errors)
    try:
        size = len(
            json.dumps(
                dict(values), ensure_ascii=False, sort_keys=True, separators=(",", ":")
            ).encode("utf-8")
        )
    except UnicodeEncodeError:
        raise ConfigValueError({"$": "invalid Unicode"}) from None
    if size > MAX_BYTES:
        raise ConfigValueError({"$": f"config exceeds {MAX_BYTES} UTF-8 bytes"})
    return size


@dataclass(frozen=True, slots=True)
class ConfigSnapshot:
    version_id: str
    declaration: str | None
    entries: tuple[tuple[str, str | int], ...] = field(repr=False)
    protocol: int = SINGLE_CONFIG_PROTOCOL


@dataclass(slots=True)
class _Scope:
    values: Mapping[tuple[str, str], str | int] = field(repr=False)
    platform: bool = True
    active: bool = True


_current: ContextVar[_Scope | None] = ContextVar("sc_config", default=None)
_collector: ContextVar[list[type] | None] = ContextVar(
    "sc_config_collector", default=None
)


@contextmanager
def _bind(scope: _Scope) -> Iterator[None]:
    token = _current.set(scope)
    try:
        yield
    finally:
        # A detached asyncio task may still have a copy of this context.
        scope.active = False
        _current.reset(token)


@contextmanager
def collect_configs() -> Iterator[list[type]]:
    classes: list[type] = []
    token = _collector.set(classes)
    try:
        with _bind(_Scope({})):
            yield classes
    finally:
        _collector.reset(token)


@contextmanager
def execution_config(
    snapshot: ConfigSnapshot | None, module_prefix: str
) -> Iterator[None]:
    values = {}
    if snapshot is not None:
        if snapshot.protocol == SINGLE_CONFIG_PROTOCOL and snapshot.declaration:
            name = f"{module_prefix}.{snapshot.declaration}"
            values = {(name, key): val for key, val in snapshot.entries}
        elif snapshot.protocol == CONFIG_PROTOCOL and snapshot.declaration is None:
            for key, val in snapshot.entries:
                declaration, _, field_name = key.rpartition(".")
                if ":" not in declaration or not field_name.isidentifier():
                    raise ConfigContextError("invalid qualified config field")
                values[f"{module_prefix}.{declaration}", field_name] = val
        else:
            raise ConfigContextError("unsupported config protocol")
    scope = _Scope(MappingProxyType(values))
    with _bind(scope):
        yield


def _name(cls: type) -> str:
    return f"{cls.__module__}:{cls.__qualname__}"


class _Field:
    def __init__(self, key: str):
        self.key = key

    def __set__(self, obj: Any, value: Any) -> None:
        _readonly()

    def __delete__(self, obj: Any) -> None:
        _readonly()

    def __get__(self, obj: Any, cls: type) -> str | int:
        scope = _current.get()
        field = (_name(cls), self.key)
        if (
            obj is None
            or scope is None
            or not scope.active
            or field not in scope.values
        ):
            raise ConfigContextError(
                f"{_name(cls)}.{self.key} is unbound. Read an instance inside a Hook "
                "or use sc_hook.testing.use_test_config in local tests."
            )
        return scope.values[field]


def _readonly(*args: Any, **kwargs: Any) -> None:
    raise AttributeError("service config is read-only")


def config[T](cls: type[T]) -> type[T]:
    """Declare one read-only service configuration with optional test defaults."""
    if (
        not isinstance(cls, type)
        or cls.__bases__ != (object,)
        or hasattr(cls, "__sc_schema__")
    ):
        raise TypeError("@config expects a plain class without inheritance")
    annotations = inspect.get_annotations(cls, eval_str=True)
    schema: dict[str, str] = {}
    defaults: dict[str, str | int] = {}
    for key, kind in annotations.items():
        if kind is not str and kind is not int:
            raise TypeError(f"{_name(cls)}.{key} must be annotated str or int")
        schema[key] = kind.__name__
        if key in vars(cls):
            defaults[key] = vars(cls)[key]
    for key in vars(cls):
        if key not in annotations and (
            not key.startswith("_")
            or key in {"__init__", "__new__", "__getattribute__", "__slots__"}
        ):
            raise TypeError(f"{_name(cls)}.{key} is not a config field")
    check_schema(schema)
    check_values(schema, defaults, partial=True)
    cls.__sc_schema__ = MappingProxyType(schema)
    cls.__sc_defaults__ = MappingProxyType(defaults)
    for key in schema:
        setattr(cls, key, _Field(key))
    cls.__setattr__ = _readonly
    cls.__delattr__ = _readonly
    collector = _collector.get()
    if collector is not None:
        collector.append(cls)
    return cls
