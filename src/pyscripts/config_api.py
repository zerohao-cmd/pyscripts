"""Administrator-only service configuration and release history."""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from typing import Any, Literal

from fastapi import APIRouter, FastAPI, Query, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, StrictBool
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import defer

from pyscripts import service_config as config
from pyscripts.db import session_scope
from pyscripts.interface_metadata import InterfaceMetadataError, parse_artifact_project
from pyscripts.models import (
    Revision,
    RevisionStatus,
    Service,
    ServiceConfigVersion,
    ServiceRelease,
)
from pyscripts.repository import (
    InvalidTransitionError,
    NotFoundError,
    PlatformRepository,
)
from pyscripts.service_config import ConfigError
from pyscripts.storage import ArtifactStoreError

router = APIRouter(prefix="/admin/services/{service_id}")
logger = logging.getLogger(__name__)


class ExpectedBinding(BaseModel):
    model_config = {"extra": "forbid"}
    expected_active_revision_id: uuid.UUID | None
    expected_active_config_version_id: uuid.UUID | None
    expected_release_id: uuid.UUID | None = None
    confirm_removal: StrictBool = False


class SaveConfig(ExpectedBinding):
    target_revision_id: uuid.UUID
    mode: Literal["APPLY", "ACTIVATE_REVISION"]
    values: dict[str, Any]


class RestoreRelease(ExpectedBinding):
    expected_release_id: uuid.UUID


def request_schema(model: type[ExpectedBinding]) -> dict:
    # The body is parsed manually for duplicate-key detection and error redaction.
    return {
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": model.model_json_schema()}},
        }
    }


def unique_keys(items: list) -> dict:
    result = dict(items)
    if len(result) != len(items):
        raise ValueError("duplicate key")
    return result


async def read_body[T: ExpectedBinding](request: Request, model: type[T]) -> T:
    # Do not reflect production values in framework validation errors.
    try:
        raw = bytearray()
        async for part in request.stream():
            # Leave room for JSON escape sequences and binding metadata.
            if len(raw) + len(part) > 512 * 1024:
                raise ConfigError("INVALID_CONFIG", "Request too large", 413)
            raw.extend(part)
        body = json.loads(raw, object_pairs_hook=unique_keys)
        return model.model_validate(body)
    except (ValueError, RecursionError):
        raise ConfigError(
            "INVALID_CONFIG", "Invalid request or duplicate keys", 422
        ) from None


async def owned(session: AsyncSession, model, service_id: uuid.UUID, row_id: uuid.UUID):
    row = await session.scalar(
        select(model).where(model.id == row_id, model.service_id == service_id)
    )
    if not row:
        raise ConfigError("NOT_FOUND", "Resource not found", 404)
    return row


async def binding(session: AsyncSession, service: Service) -> dict:
    active = await config.active_config(session, service)
    release = await config.latest_release(session, service.id)
    return {
        "active_revision_id": service.active_revision_id,
        "active_config_version_id": service.active_config_version_id,
        "active_config_version": active.version if active else None,
        "release_id": release.id if release else None,
        "service_status": service.status,
    }


@router.get("/config")
async def form(
    service_id: uuid.UUID, request: Request, revision_id: uuid.UUID | None = None
) -> dict:
    async with session_scope(request.app.state.session_factory) as session:
        service = await session.scalar(
            select(Service).where(Service.id == service_id).with_for_update(read=True)
        )
        if not service:
            raise ConfigError("NOT_FOUND", "Service not found", 404)
        target_id = revision_id or service.active_revision_id
        if target_id:
            target = await owned(session, Revision, service_id, target_id)
        else:
            target = await session.scalar(
                select(Revision)
                .where(
                    Revision.service_id == service_id,
                    Revision.status == RevisionStatus.READY,
                )
                .order_by(Revision.created_at.desc(), Revision.id)
                .limit(1)
            )
        result = await binding(session, service)
        if not target:
            return dict(
                **result,
                target_revision_id=None,
                fields=[],
                initial_values={},
                missing_fields=[],
                removed_fields=[],
                removed_classes=[],
                config_status="NOT_REQUIRED",
            )
        active = await config.active_config(session, service)
        return dict(
            **result,
            target_revision_id=target.id,
            revision=target.revision,
            revision_status=target.status,
            **config.compare(target, active),
        )


def summary(row) -> dict:
    return {
        "id": row.id,
        "version": row.version,
        "revision_id": row.revision_id,
        "source": row.source,
        "restored_from_id": row.restored_from_id,
        "created_by": row.created_by,
        "created_at": row.created_at,
    }


@router.get("/config/versions")
async def versions(
    service_id: uuid.UUID,
    request: Request,
    before: int | None = None,
    limit: int = Query(30, ge=1, le=100),
) -> list[dict]:
    async with session_scope(request.app.state.session_factory) as session:
        service = await PlatformRepository(session).get_service(service_id)
        table = ServiceConfigVersion
        query = select(table).where(table.service_id == service_id)
        if before is not None:
            query = query.where(table.version < before)
        rows = await session.scalars(
            query.order_by(table.version.desc())
            .limit(limit)
            .options(defer(ServiceConfigVersion.values))
        )
        return [
            dict(**summary(row), active=row.id == service.active_config_version_id)
            for row in rows
        ]


@router.get("/config/versions/{version_id}")
async def detail(
    service_id: uuid.UUID, version_id: uuid.UUID, request: Request
) -> dict:
    async with session_scope(request.app.state.session_factory) as session:
        service = await PlatformRepository(session).get_service(service_id)
        row = await owned(session, ServiceConfigVersion, service_id, version_id)
        origin = await owned(session, Revision, service_id, row.revision_id)
        active = await config.active_config(session, service)
        current = active.for_manifest(origin.manifest) if active else {}
        changed = sorted(
            k
            for k in current.keys() | row.values.keys()
            if current.get(k) != row.values.get(k)
        )
        return dict(
            **summary(row),
            schema=origin.manifest["config_schema"],
            values=row.values,
            compatible=config.can_restore(active, row, origin),
            config_class=origin.manifest.get("config_class"),
            changed_fields=changed,
            active=service.active_config_version_id == row.id,
        )


@router.get("/releases")
async def releases(
    service_id: uuid.UUID,
    request: Request,
    before: int | None = None,
    limit: int = Query(30, ge=1, le=100),
) -> list[dict]:
    async with session_scope(request.app.state.session_factory) as session:
        service = await PlatformRepository(session).get_service(service_id)
        active = (
            await session.get(Revision, service.active_revision_id)
            if service.active_revision_id
            else None
        )
        current = (
            config.class_names(
                active.manifest.get("config_schema", {}),
                active.manifest.get("config_class"),
            )
            if active
            else set()
        )
        table = ServiceRelease
        query = (
            select(
                table,
                Revision.revision,
                ServiceConfigVersion.version,
                Revision.manifest["config_schema"],
                Revision.manifest["config_class"].as_string(),
            )
            .join(Revision, Revision.id == table.revision_id)
            .outerjoin(
                ServiceConfigVersion, ServiceConfigVersion.id == table.config_version_id
            )
            .where(table.service_id == service_id)
        )
        if before is not None:
            query = query.where(table.version < before)
        rows = await session.execute(query.order_by(table.version.desc()).limit(limit))
        return [
            dict(
                **summary(row),
                revision=revision,
                runtime_profile=row.runtime_profile,
                runtime_profile_version_id=row.runtime_profile_version_id,
                config_version_id=row.config_version_id,
                config_version=number,
                removed_classes=sorted(
                    current - config.class_names(schema or {}, declaration)
                ),
            )
            for row, revision, number, schema, declaration in rows
        ]


async def apply_change(
    service_id: uuid.UUID,
    request: Request,
    response: Response,
    body: ExpectedBinding,
    *,
    version_id: uuid.UUID | None = None,
    release_id: uuid.UUID | None = None,
) -> dict:
    state = request.app.state
    actor = request.state.admin.username
    try:
        async with session_scope(state.session_factory) as session:
            repository = PlatformRepository(session)
            service = await repository.lock_service(service_id)
            latest = await config.latest_release(session, service.id)
            if (
                body.expected_active_revision_id != service.active_revision_id
                or body.expected_active_config_version_id
                != service.active_config_version_id
                or (
                    "expected_release_id" in body.model_fields_set
                    and body.expected_release_id != (latest.id if latest else None)
                )
            ):
                raise ConfigError(
                    "CONFIG_CONFLICT", "Active binding changed. Reload before saving."
                )
            release = (
                await owned(session, ServiceRelease, service_id, release_id)
                if release_id
                else None
            )
            target_id = (
                release.revision_id
                if release
                else body.target_revision_id
                if isinstance(body, SaveConfig)
                else service.active_revision_id
            )
            if not target_id:
                raise ConfigError("CONFIG_NOT_READY", "No active revision")
            target = await owned(session, Revision, service_id, target_id)
            values = body.values if isinstance(body, SaveConfig) else None
            if release or (
                isinstance(body, SaveConfig) and body.mode == "ACTIVATE_REVISION"
            ):
                if not release and target.status != RevisionStatus.READY:
                    raise ConfigError("CONFIG_CONFLICT", "Select a READY revision")
                await repository.activate_revision(
                    service_id,
                    target.id,
                    actor=actor,
                    values=values,
                    confirm_removal=body.confirm_removal,
                    release=release,
                )
            else:
                if (
                    target.id != service.active_revision_id
                    or target.status != RevisionStatus.ACTIVE
                ):
                    raise ConfigError("CONFIG_CONFLICT", "Select the active revision")
                if not target.manifest.get("config_schema"):
                    raise ConfigError(
                        "CONFIG_SCHEMA_MISMATCH", "Active revision has no config"
                    )
                restore = (
                    await owned(session, ServiceConfigVersion, service.id, version_id)
                    if version_id
                    else None
                )
                changed = await config.select_config(
                    session,
                    service,
                    target,
                    actor=actor,
                    values=values,
                    restore=restore,
                )
                if changed:
                    await config.record_release(
                        session,
                        service,
                        target,
                        "CONFIG_RESTORE" if restore else "CONFIG",
                        actor,
                    )
            result = await binding(session, service)
            if (
                not release
                and service.active_config_version_id
                and service.active_config_version_id
                != body.expected_active_config_version_id
            ):
                response.status_code = 201
    except IntegrityError:
        raise ConfigError(
            "CONFIG_CONFLICT", "Concurrent change. Reload before saving."
        ) from None
    # Refresh is also retried by the periodic registry reconciler.
    try:
        await state.grpc_routes.refresh(state.session_factory)
    except Exception:
        logger.exception(
            "gRPC route refresh failed after release %s", result["release_id"]
        )
    return result


@router.post("/config/versions", openapi_extra=request_schema(SaveConfig))
async def save(service_id: uuid.UUID, request: Request, response: Response) -> dict:
    return await apply_change(
        service_id, request, response, await read_body(request, SaveConfig)
    )


@router.post(
    "/config/versions/{version_id}/restore",
    openapi_extra=request_schema(ExpectedBinding),
)
async def restore_config(
    service_id: uuid.UUID, version_id: uuid.UUID, request: Request, response: Response
) -> dict:
    return await apply_change(
        service_id,
        request,
        response,
        await read_body(request, ExpectedBinding),
        version_id=version_id,
    )


@router.post(
    "/releases/{release_id}/restore", openapi_extra=request_schema(RestoreRelease)
)
async def restore_release(
    service_id: uuid.UUID, release_id: uuid.UUID, request: Request, response: Response
) -> dict:
    body = await read_body(request, RestoreRelease)
    # Download and verify the immutable artifact before taking any write locks.
    state = request.app.state
    async with session_scope(state.session_factory) as session:
        release = await owned(session, ServiceRelease, service_id, release_id)
        target = await owned(session, Revision, service_id, release.revision_id)
    try:
        uri = state.artifact_store.distribution_uri(target.artifact_uri)
        await asyncio.to_thread(parse_artifact_project, uri, target.artifact_digest)
    except (InterfaceMetadataError, ArtifactStoreError, OSError):
        raise ConfigError(
            "RELEASE_UNAVAILABLE", "Release artifact unavailable or invalid"
        ) from None
    return await apply_change(
        service_id, request, response, body, release_id=release_id
    )


def install(app: FastAPI) -> None:
    app.include_router(router)

    @app.exception_handler(ConfigError)
    async def config_error(request: Request, exc: ConfigError):
        return JSONResponse(
            status_code=exc.status,
            content={"detail": exc.detail},
            headers={"Cache-Control": "no-store"},
        )

    @app.exception_handler(NotFoundError)
    async def not_found(request: Request, exc: NotFoundError):
        return JSONResponse(status_code=404, content={"detail": str(exc)})

    @app.exception_handler(InvalidTransitionError)
    async def transition(request: Request, exc: InvalidTransitionError):
        return JSONResponse(status_code=409, content={"detail": str(exc)})
