"""Explicit test-only configuration overrides for local scripts and fixtures."""

from collections.abc import Iterator
from contextlib import contextmanager
from types import MappingProxyType

from ._config import ConfigContextError, _bind, _current, _name, _Scope, check_values


@contextmanager
def use_test_config(cls: type, **overrides: str | int) -> Iterator[None]:
    scope = _current.get()
    if scope is not None and scope.platform:
        raise ConfigContextError("test configuration is disabled on the platform")
    if "__sc_schema__" not in vars(cls):
        raise TypeError("expected an @config class")
    values = {**cls.__sc_defaults__, **overrides}
    check_values(cls.__sc_schema__, values)
    with _bind(_Scope(_name(cls), MappingProxyType(values), platform=False)):
        yield
