"""Read one CodeConfig snapshot at process startup. Never export it to os.environ."""

from __future__ import annotations

import os
import re
import ssl

import httpx
from pydantic_settings import EnvSettingsSource


class CodeConfigError(RuntimeError):
    """Startup error safe to log without the request or the response body."""


def _endpoint(origin: str) -> str:
    try:
        url = httpx.URL(origin)
    except (ValueError, httpx.InvalidURL):
        raise CodeConfigError("Invalid CONFIG_BASE_URL") from None
    if (
        not url.host
        or url.userinfo
        or url.raw_path != b"/"
        or url.fragment
        or "\\" in origin
        or (
            url.scheme != "https"
            and not (
                url.scheme == "http" and url.host in {"localhost", "127.0.0.1", "::1"}
            )
        )
    ):
        raise CodeConfigError(
            "CONFIG_BASE_URL must be an HTTPS origin or loopback HTTP"
        )
    return str(url.copy_with(path="/api/v1/config"))


def _fetch() -> dict[str, str]:
    origin = os.environ.get("CONFIG_BASE_URL", "")
    token = os.environ.get("CONFIG_TOKEN", "")
    if not origin.strip() or not token.strip():
        raise CodeConfigError(
            "CodeConfig requires both CONFIG_BASE_URL and CONFIG_TOKEN in the process environment"
        )
    if not re.fullmatch(r"cfg_[A-Za-z0-9_-]+", token):
        raise CodeConfigError(
            "CONFIG_TOKEN must be a CodeConfig application token (cfg_)"
        )
    endpoint = _endpoint(origin)
    try:
        response = httpx.get(
            endpoint,
            headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            verify=ssl.create_default_context(),
            follow_redirects=False,
            trust_env=False,
            timeout=5,
        )
    except (httpx.HTTPError, OSError):
        raise CodeConfigError("Unable to connect to CodeConfig") from None
    if response.status_code != 200:
        raise CodeConfigError(f"CodeConfig returned HTTP {response.status_code}")
    try:
        values = response.json()
    except (ValueError, RecursionError):
        raise CodeConfigError("Invalid CodeConfig JSON") from None
    if not isinstance(values, dict) or not all(
        isinstance(v, str) for v in values.values()
    ):
        raise CodeConfigError("Expected a CodeConfig string dictionary")
    return values


class CodeConfigSource(EnvSettingsSource):
    """Apply Pydantic's env parsing and aliases exclusively to CodeConfig data."""

    def _load_env_vars(self) -> dict[str, str]:
        # CodeConfig keys are case sensitive. Pydantic's env source uses lower-case keys.
        return {
            key.lower(): value
            for key, value in _fetch().items()
            if key.startswith("PYSCRIPTS_") and key == key.upper()
        }

    def __call__(self) -> dict[str, object]:
        values = super().__call__()
        if not values:
            raise CodeConfigError("CodeConfig has no enabled pyscripts settings")
        return values
