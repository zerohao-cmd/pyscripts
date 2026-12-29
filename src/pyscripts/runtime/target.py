"""Serializable dispatch metadata without control-plane dependencies."""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from sc_hook._config import ConfigSnapshot


def manifest_timeout(endpoint: Mapping[str, Any]) -> float | None:
    """Old flat manifests may have a business parameter named time_out."""
    value = endpoint.get("time_out")
    return endpoint.get("$time_out") if isinstance(value, Mapping) else value


@dataclass(frozen=True, slots=True)
class ResolvedEndpoint:
    service_id: uuid.UUID
    service_name: str
    revision_id: uuid.UUID
    revision: str
    artifact_uri: str
    artifact_digest: str
    runtime_profile: str
    endpoint_manifest: list[dict[str, Any]]
    endpoint_id: str
    task_type: str
    entrypoint: str
    grpc: dict[str, str] | None = None
    environment_digest: str | None = None
    runtime_env: dict[str, Any] | None = None
    worker_pool: str | None = None
    runtime_profile_version_id: uuid.UUID | None = None
    num_cpus: float | None = None
    num_gpus: float | None = None
    io_type: tuple[str, ...] = ("rest",)
    pip_source: str = "default"
    pip_index_url: str | None = None
    config_version_id: uuid.UUID | None = None
    config_class: str | None = None
    config_schema: dict = field(default_factory=dict)
    config_snapshot: ConfigSnapshot | None = field(default=None, repr=False)
    parameter_order: tuple[str, ...] = ()
    optional_parameters: tuple[str, ...] = ()
    time_out: float | None = None
    async_task: bool = False

    def timeout_seconds(self, default: float) -> float:
        return self.time_out if self.time_out is not None else default


@dataclass(frozen=True, slots=True)
class ServiceDispatch:
    """Opaque, invocation-scoped authority. Never put this in business context."""

    router: Any = field(repr=False)
    token: str = field(repr=False)
    depth: int
    invocation_timeout_seconds: float


@dataclass(frozen=True, slots=True)
class ServiceReply:
    value: Any = field(default=None, repr=False)
    code: str | None = None
    message: str = ""
