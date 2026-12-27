"""Configuration validation and immutable bindings shared by both transports."""

from __future__ import annotations

import hashlib
import json
import uuid
from collections import OrderedDict
from dataclasses import dataclass, field
from threading import Lock
from typing import Any

from sc_hook._config import (
    CONFIG_PROTOCOL,
    SINGLE_CONFIG_PROTOCOL,
    ConfigSnapshot,
    ConfigValueError,
    check_values,
)
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from pyscripts.hook_sdk import supports_published_sdk
from pyscripts.models import (
    OutboxEvent,
    Revision,
    RevisionRuntimeProfile,
    RevisionStatus,
    Service,
    ServiceConfigVersion,
    ServiceRelease,
)
from pyscripts.schemas import validate_config_schema


class ConfigError(Exception):
    def __init__(
        self,
        code: str,
        message: str,
        status: int = 409,
        fields: dict[str, str] | None = None,
    ):
        super().__init__(message)
        self.status = status
        self.detail = {"code": code, "message": message, "fields": fields or {}}


def schema_digest(schema: dict) -> str:
    data = json.dumps(schema, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(data.encode()).hexdigest()


def schema_types(manifest: dict) -> dict[str, str]:
    return {k: v["type"] for k, v in manifest.get("config_schema", {}).items()}


def supports_config(manifest: dict) -> bool:
    if not any(
        key in manifest for key in ("config_class", "config_schema", "config_protocol")
    ):
        return supports_published_sdk(manifest)
    try:
        declaration = manifest.get("config_class")
        validate_config_schema(declaration, manifest["config_schema"])
        return bool(
            manifest.get("config_protocol")
            == (SINGLE_CONFIG_PROTOCOL if declaration else CONFIG_PROTOCOL)
            and supports_published_sdk(manifest)
            and manifest["config_schema_digest"]
            == schema_digest(manifest["config_schema"])
        )
    except (AttributeError, KeyError, TypeError, ValueError):
        return False


def class_names(fields: dict, declaration: str | None) -> set[str]:
    if declaration:
        return {declaration}
    return {key.rpartition(".")[0] for key in fields}


def _align[T](
    old: dict[str, T], previous_class: str | None, target_class: str | None
) -> dict[str, T]:
    # Only the legacy single-class format has bare keys. When crossing formats,
    # match the full declaration, never copy a value to another class by suffix.
    if previous_class and previous_class != target_class:
        return {f"{previous_class}.{key}": value for key, value in old.items()}
    if target_class and not previous_class:
        return {
            key.removeprefix(f"{target_class}."): value for key, value in old.items()
        }
    return old


@dataclass(frozen=True)
class ActiveConfig:
    version: int
    config_schema_digest: str
    declaration: str | None
    values: dict = field(repr=False)

    def for_manifest(self, manifest: dict) -> dict:
        if not manifest.get("config_schema"):
            return self.values
        return _align(self.values, self.declaration, manifest.get("config_class"))


def can_restore(
    active: ActiveConfig | None, version: ServiceConfigVersion, origin: Revision
) -> bool:
    # Protocol 1 hashes bare fields, so the digest alone cannot distinguish
    # two unrelated single classes that happen to have the same shape.
    return bool(
        active
        and active.config_schema_digest == version.config_schema_digest
        and active.declaration == origin.manifest.get("config_class")
    )


def compare(revision: Revision, active: ActiveConfig | None) -> dict[str, Any]:
    old = active.for_manifest(revision.manifest) if active else {}
    schema = schema_types(revision.manifest)
    fields, missing, initial = [], [], {}
    for name, kind in schema.items():
        if name not in old:
            change = "ADDED"
        elif type(old[name]) is not (int if kind == "int" else str):
            change = "TYPE_CHANGED"
        else:
            change = "UNCHANGED"
            initial[name] = old[name]
        fields.append({"name": name, "type": kind, "change": change})
        if change != "UNCHANGED":
            missing.append(name)
    current = class_names(active.values, active.declaration) if active else set()
    removed = sorted(
        current - class_names(schema, revision.manifest.get("config_class"))
    )
    if removed:
        status = "REMOVAL_PENDING"
    elif not schema:
        status = "NOT_REQUIRED"
    else:
        status = "PENDING" if missing else "COMPLETE"
    return {
        "config_status": status,
        "missing_fields": missing,
        "fields": fields,
        "removed_fields": sorted(old.keys() - schema.keys()),
        "removed_classes": removed,
        "initial_values": initial,
    }


def revision_status(revision: Revision, active: ActiveConfig | None) -> dict:
    diff = compare(revision, active)
    return {
        "config_status": diff["config_status"],
        "missing_fields": diff["missing_fields"],
        "can_activate": revision.status == RevisionStatus.READY
        and diff["config_status"] in ("COMPLETE", "NOT_REQUIRED")
        and supports_config(revision.manifest),
    }


async def pending_services(
    session: AsyncSession, services: list[Service]
) -> set[uuid.UUID]:
    """Compare READY schemas in bulk without loading any production values."""
    active_ids = {s.active_revision_id for s in services if s.active_revision_id}
    rows = (
        await session.execute(
            select(
                Revision.service_id,
                Revision.id,
                Revision.manifest["config_schema"],
                Revision.manifest["config_class"].as_string(),
            ).where(
                Revision.service_id.in_([s.id for s in services]),
                (Revision.status == RevisionStatus.READY) | Revision.id.in_(active_ids),
            )
        )
    ).all()
    current = {
        sid: (schema or {}, name)
        for sid, rid, schema, name in rows
        if rid in active_ids
    }
    waiting = set()
    for sid, rid, schema, name in rows:
        if rid in active_ids:
            continue
        old, previous_class = current.get(sid, ({}, None))
        previous = _align(old, previous_class, name)
        if class_names(old, previous_class) - class_names(schema or {}, name) or any(
            previous.get(k) != field for k, field in (schema or {}).items()
        ):
            waiting.add(sid)
    return waiting


async def active_config(session: AsyncSession, service: Service) -> ActiveConfig | None:
    if not service.active_config_version_id:
        return None
    # A single-class revision can reuse an older version after moving its
    # declaration. Use the active code's class name, not the version's origin.
    row = (
        await session.execute(
            select(
                ServiceConfigVersion.version,
                ServiceConfigVersion.config_schema_digest,
                Revision.manifest["config_class"].as_string(),
                ServiceConfigVersion.values,
            )
            .join(Revision, Revision.id == service.active_revision_id)
            .where(
                ServiceConfigVersion.id == service.active_config_version_id,
                ServiceConfigVersion.service_id == service.id,
                Revision.service_id == service.id,
            )
        )
    ).one_or_none()
    if row is None:
        raise ConfigError("CONFIG_NOT_READY", "Active configuration unavailable")
    return ActiveConfig(*row)


async def select_config(
    session: AsyncSession,
    service: Service,
    revision: Revision,
    *,
    values: dict | None = None,
    confirm_removal: bool = False,
    actor: str = "system",
    restore: ServiceConfigVersion | None = None,
    release: ServiceRelease | None = None,
) -> bool:
    """Called only while holding the service lock. Return whether a version was created."""
    active = await active_config(session, service)
    diff = compare(revision, active)
    schema = schema_types(revision.manifest)
    digest = revision.manifest.get("config_schema_digest")
    if diff["config_status"] == "REMOVAL_PENDING" and not confirm_removal:
        raise ConfigError(
            "CONFIG_REMOVAL_PENDING",
            "Confirm removal of configuration classes",
            fields=dict.fromkeys(
                diff["removed_classes"], "removal requires confirmation"
            ),
        )
    if release:
        if release.service_id != service.id or release.revision_id != revision.id:
            raise ConfigError(
                "RELEASE_INVALID", "Release does not belong to this revision"
            )
        if bool(release.config_version_id) != bool(schema):
            raise ConfigError(
                "CONFIG_SCHEMA_MISMATCH", "Release configuration is invalid"
            )
        if release.config_version_id:
            restore = await session.get(ServiceConfigVersion, release.config_version_id)
            if not restore:
                raise ConfigError(
                    "CONFIG_NOT_READY", "Release configuration unavailable"
                )
    if restore:
        if restore.service_id != service.id or restore.config_schema_digest != digest:
            prior = restore.values if restore.service_id == service.id else {}
            differences = {
                key: "incompatible field"
                for key in schema.keys() | prior.keys()
                if key not in schema
                or key not in prior
                or type(prior[key]).__name__ != schema[key]
            }
            raise ConfigError(
                "CONFIG_SCHEMA_MISMATCH",
                "Incompatible configuration schema",
                fields=differences,
            )
        if not release:
            origin = await session.get(Revision, restore.revision_id)
            if (
                not origin
                or origin.service_id != service.id
                or not can_restore(active, restore, origin)
            ):
                raise ConfigError(
                    "CONFIG_SCHEMA_MISMATCH",
                    "Configuration classes differ. Restore the complete release instead.",
                )
        values = restore.values
    if values is None and diff["missing_fields"]:
        raise ConfigError(
            "CONFIG_NOT_READY",
            "Production configuration required",
            fields=dict.fromkeys(diff["missing_fields"], "required"),
        )
    data = values if values is not None else diff["initial_values"]
    try:
        check_values(schema, data)
    except ConfigValueError as error:
        raise ConfigError(
            "INVALID_CONFIG", "Invalid production configuration", 422, error.errors
        ) from None

    if release or not schema:
        service.active_config_version_id = (
            release.config_version_id if release else None
        )
        return False
    if (
        not restore
        and active
        and active.declaration == revision.manifest.get("config_class")
        and digest == active.config_schema_digest
        and active.values == data
    ):
        return False
    number = await session.scalar(
        select(func.max(ServiceConfigVersion.version)).where(
            ServiceConfigVersion.service_id == service.id
        )
    )
    row = ServiceConfigVersion(
        service_id=service.id,
        revision_id=revision.id,
        version=(number or 0) + 1,
        config_schema_digest=digest,
        values=data,
        created_by=actor,
        source="RESTORE" if restore else ("MANUAL" if values is not None else "AUTO"),
        restored_from_id=restore.id if restore else None,
    )
    session.add(row)
    await session.flush()
    service.active_config_version_id = row.id
    return True


async def latest_release(
    session: AsyncSession, service_id: uuid.UUID
) -> ServiceRelease | None:
    return await session.scalar(
        select(ServiceRelease)
        .where(ServiceRelease.service_id == service_id)
        .order_by(ServiceRelease.version.desc())
        .limit(1)
    )


async def record_release(
    session: AsyncSession,
    service: Service,
    revision: Revision,
    source: str,
    actor: str = "system",
    restored: ServiceRelease | None = None,
) -> ServiceRelease:
    previous = await latest_release(session, service.id)
    binding = await session.get(RevisionRuntimeProfile, revision.id)
    runtime_id = binding.runtime_profile_version_id if binding else None
    if (
        previous
        and previous.revision_id == revision.id
        and previous.config_version_id == service.active_config_version_id
        and previous.runtime_profile_version_id == runtime_id
    ):
        return previous
    release = ServiceRelease(
        service_id=service.id,
        version=previous.version + 1 if previous else 1,
        revision_id=revision.id,
        config_version_id=service.active_config_version_id,
        runtime_profile_version_id=runtime_id,
        runtime_profile=revision.runtime_profile,
        created_by=actor,
        source=source,
        restored_from_id=restored.id if restored else None,
    )
    session.add(release)
    await session.flush()
    session.add(
        OutboxEvent(
            topic="service.released",
            aggregate_id=str(service.id),
            payload={
                "service_id": str(service.id),
                "release_id": str(release.id),
                "revision_id": str(revision.id),
                "source": source,
                "config_version_id": str(release.config_version_id)
                if release.config_version_id
                else None,
            },
        )
    )
    return release


# Immutable values only. Never cache which version is active or a negative lookup.
_cache: OrderedDict[tuple[uuid.UUID, uuid.UUID, str], tuple] = OrderedDict()
_cache_lock = Lock()
CACHE_SIZE = 256


def evict_service(service_id: uuid.UUID) -> None:
    with _cache_lock:
        for key in tuple(_cache):
            if key[0] == service_id:
                del _cache[key]


async def snapshot(
    session: AsyncSession,
    service_id: uuid.UUID,
    version_id: uuid.UUID | None,
    declaration: str | None,
    schema: dict,
) -> ConfigSnapshot | None:
    if not schema and not declaration and version_id is None:
        return None
    if not version_id or not schema:
        raise ConfigError("CONFIG_NOT_READY", "Missing production configuration")
    digest = schema_digest(schema)
    key = (service_id, version_id, digest)
    with _cache_lock:
        entries = _cache.get(key)
        if entries is not None:
            _cache.move_to_end(key)
    if entries is None:
        version = await session.get(ServiceConfigVersion, version_id)
        if (
            not version
            or version.service_id != service_id
            or version.config_schema_digest != digest
        ):
            raise ConfigError("CONFIG_NOT_READY", "Invalid configuration binding")
        try:
            check_values(
                {k: item["type"] for k, item in schema.items()}, version.values
            )
        except (ValueError, TypeError):
            raise ConfigError(
                "CONFIG_NOT_READY", "Invalid production configuration"
            ) from None
        entries = tuple(version.values.items())
        with _cache_lock:
            _cache[key] = entries
            if len(_cache) > CACHE_SIZE:
                _cache.popitem(last=False)
    return ConfigSnapshot(
        str(version_id),
        declaration,
        entries,
        protocol=SINGLE_CONFIG_PROTOCOL if declaration else CONFIG_PROTOCOL,
    )
