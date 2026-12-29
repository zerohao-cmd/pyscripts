"""Shared authorization, idempotency and read semantics for both transports."""

from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from typing import Any

from google.protobuf.descriptor_pb2 import FileDescriptorSet
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from pyscripts.api_tokens import bearer_token, hash_api_token
from pyscripts.contracts.builder import ProtoContractPublisher
from pyscripts.contracts.task_api import methods
from pyscripts.contracts.validation import ContractValidationError, decode_value
from pyscripts.db import session_scope
from pyscripts.models import (
    ApiContract,
    Invocation,
    InvocationStatus,
    RevisionContract,
    TaskPayload,
    TaskRequest,
)
from pyscripts.repository import NotFoundError, PlatformRepository
from pyscripts.runtime.protobuf import (
    GrpcEndpointDefinition,
    build_codecs,
    generated_request_arguments,
)
from pyscripts.schemas import ENDPOINT_ID, SERVICE_NAME, EndpointSpec
from pyscripts.service_config import ConfigError
from pyscripts.tasks.payloads import PayloadStore


class TaskError(Exception):
    def __init__(self, status: int, code: str):
        self.status = status
        self.code = code
        super().__init__(code)


class Submission(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    service: str = Field(pattern=SERVICE_NAME.pattern)
    endpoint: str = Field(pattern=ENDPOINT_ID.pattern)
    params: dict[str, Any]


class TaskInfo(BaseModel):
    task_id: uuid.UUID
    service: str
    endpoint: str
    revision: str
    transport: str
    status: InvocationStatus
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    error_code: str | None
    error: str | None
    available_formats: list[str]
    format_errors: dict[str, str]
    result_expires_at: datetime | None
    dedup_expires_at: datetime | None
    contract_id: uuid.UUID | None
    grpc_result_method: str | None
    retry_after_ms: int


def identity(value: str) -> uuid.UUID:
    try:
        return uuid.UUID(value)
    except (TypeError, ValueError, AttributeError):
        raise TaskError(422, "INVALID_TASK_ID") from None


def utc(value):
    return (
        value.replace(tzinfo=UTC) if value is not None and not value.tzinfo else value
    )


def info(task: TaskRequest, call: Invocation) -> TaskInfo:
    expires = utc(task.result_expires_at)
    expired = expires and expires <= datetime.now(UTC)
    return TaskInfo(
        task_id=task.task_id,
        service=task.service_name,
        revision=task.revision,
        endpoint=call.endpoint_id,
        transport=call.transport,
        status=call.status,
        created_at=utc(call.created_at),
        started_at=utc(call.started_at),
        finished_at=utc(call.finished_at),
        error_code=task.error_code,
        error=call.error,
        available_formats=[] if expired else task.formats,
        format_errors=task.format_errors,
        result_expires_at=expires,
        dedup_expires_at=utc(task.dedup_expires_at),
        contract_id=task.contract_id,
        grpc_result_method=task.result_method,
        retry_after_ms=0 if call.finished_at else 1000,
    )


def endpoint_spec(target):
    return EndpointSpec.from_manifest(
        next(
            item
            for item in target.endpoint_manifest
            if item["id"] == target.endpoint_id
        )
    )


def canonical(obj):
    return json.dumps(
        obj, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":")
    ).encode()


class TaskService:
    def __init__(self, factory, settings, store):
        self.factory, self.settings = factory, settings
        self.payloads = PayloadStore(factory, store, settings)
        self.artifacts = store
        self.dispatcher = None
        self.codecs = lru_cache(maxsize=128)(self._load_codecs)

    def _load_codecs(self, uri, digest, service, method):
        wire = ProtoContractPublisher.read_bytes(self.artifacts.distribution_uri(uri))
        if hashlib.sha256(wire).hexdigest() != digest.removeprefix("sha256:"):
            raise ValueError("descriptor checksum mismatch")
        files = FileDescriptorSet.FromString(wire).file
        definition = GrpcEndpointDefinition(service, method)
        return build_codecs({f.name: f for f in files}, [(method, definition)])[1][
            method
        ]

    async def _validate_grpc(self, target, descriptor, payload):
        if not descriptor:
            raise TaskError(503, "CONTRACT_UNAVAILABLE")
        try:
            codec = await asyncio.to_thread(
                self.codecs, *descriptor, target.grpc["service"], target.grpc["method"]
            )
        except Exception:  # noqa: BLE001 - never expose artifact URLs or protobuf contents
            raise TaskError(503, "CONTRACT_UNAVAILABLE") from None
        try:
            generated_request_arguments(
                codec.parse_request(payload), endpoint_spec(target).parameters
            )
        except Exception:  # noqa: BLE001 - never expose artifact URLs or protobuf contents
            raise TaskError(422, "INVALID_PAYLOAD") from None

    async def authenticate(self, authorization):
        token = bearer_token(authorization)
        if token:
            async with self.factory() as session:
                owner = await PlatformRepository(session).api_token_id(
                    hash_api_token(token)
                )
                if owner:
                    return owner
        raise TaskError(401, "UNAUTHENTICATED")

    async def _lookup(self, session, owner, task_id, digest=None):
        row = (
            await session.execute(
                select(TaskRequest, Invocation)
                .outerjoin(Invocation, Invocation.id == TaskRequest.task_id)
                .where(TaskRequest.task_id == task_id)
            )
        ).one_or_none()
        if not row:
            if digest is not None:
                return None
            raise TaskError(404, "TASK_NOT_FOUND")
        task, call = row
        if task.owner_token_id != owner:
            raise TaskError(404, "TASK_NOT_FOUND")
        if task.deleted or call is None:
            raise TaskError(410, "TASK_DELETED")
        if digest and task.request_digest != digest:
            raise TaskError(409, "TASK_ID_CONFLICT")
        return info(task, call)

    async def get_status(self, owner, task_id):
        async with self.factory() as session:
            return await self._lookup(session, owner, task_id)

    async def get_result(
        self, owner, task_id, method=None, *, rest_target: tuple[str, str] | None = None
    ):
        kind = "GRPC" if method else "REST"
        async with self.factory() as session:
            status = await self._lookup(session, owner, task_id)
            # Match the original invocation before revealing state or reading S3.
            # Resolving the current endpoint would break reads after a release.
            if rest_target is not None and rest_target != (status.service, status.endpoint):
                raise TaskError(404, "TASK_NOT_FOUND")
            if method and method != status.grpc_result_method:
                raise TaskError(409, "RESULT_FORMAT_MISMATCH")
            if not status.finished_at:
                raise TaskError(202, "RESULT_NOT_READY")
            if status.result_expires_at and status.result_expires_at <= datetime.now(
                UTC
            ):
                raise TaskError(410, "RESULT_EXPIRED")
            if kind not in status.available_formats:
                code = status.format_errors.get(kind) or (
                    "RESULT_FORMAT_MISMATCH"
                    if status.available_formats
                    else (
                        "OUTCOME_UNKNOWN"
                        if status.error_code == "OUTCOME_UNKNOWN"
                        else "NO_RESULT"
                    )
                )
                raise TaskError(409, code)
            payload = await session.get(TaskPayload, (task_id, kind))
            if payload is None:
                raise TaskError(503, "STORAGE_UNAVAILABLE")
        return await self.payloads.read(payload)

    async def submit(
        self, owner, task_id, service, endpoint, payload: bytes, *, method=None
    ):
        transport = "GRPC" if method else "REST"
        target_key = method or [service, endpoint]
        digest = hashlib.sha256(
            canonical([1, transport, target_key]) + b"\0" + payload
        ).hexdigest()
        async with self.factory() as session:
            existing = await self._lookup(session, owner, task_id, digest)
            if existing:
                return existing, False
        if len(payload) > self.payloads.limit:
            raise TaskError(413, "REQUEST_TOO_LARGE")
        if not self.settings.task_submission_enabled:
            raise TaskError(503, "SUBMISSION_DISABLED")
        if service is None:
            raise TaskError(404, "ENDPOINT_NOT_FOUND")
        if not self.dispatcher or not self.payloads.enabled:
            raise TaskError(503, "STORAGE_UNAVAILABLE")
        return await self.dispatcher.dispatch(
            owner, task_id, digest, service, endpoint, payload, method
        )

    async def _validate(self, session, service, endpoint, payload, method):
        transport = "grpc" if method else "rest"
        repo = PlatformRepository(session)
        try:
            target = await repo.resolve_endpoint(service, endpoint)
            if transport not in target.io_type:
                raise NotFoundError
            target = await repo.bind_config(target)
            data = (
                payload
                if method
                else decode_value(
                    json.loads(payload), endpoint_spec(target).request_schema
                )
            )
        except NotFoundError:
            raise TaskError(404, "ENDPOINT_NOT_FOUND") from None
        except ConfigError:
            raise TaskError(409, "CONFIG_NOT_READY") from None
        except ContractValidationError:
            raise TaskError(422, "INVALID_PAYLOAD") from None
        if method and (
            not target.grpc
            or not target.grpc.get("generated")
            or method != methods(target.grpc["service"], target.grpc["method"])[0]
        ):
            raise TaskError(404, "ENDPOINT_NOT_FOUND")
        return target, data

    async def register(
        self, owner, task_id, digest, service, endpoint, payload, method, dispatch_id
    ):
        # Load and verify the descriptor outside the registration transaction.
        # The service may be republished in between, so fence by contract ID.
        if method:
            async with self.factory() as session:
                target, _ = await self._validate(
                    session, service, endpoint, payload, method
                )
                contract = (
                    await session.execute(
                        select(
                            ApiContract.id,
                            ApiContract.descriptor_uri,
                            ApiContract.schema_digest,
                        )
                        .join(
                            RevisionContract,
                            RevisionContract.contract_id == ApiContract.id,
                        )
                        .where(RevisionContract.revision_id == target.revision_id)
                    )
                ).one_or_none()
            await self._validate_grpc(
                target, contract[1:] if contract else None, payload
            )

        async with session_scope(self.factory) as session:
            pg = session.get_bind().dialect.name == "postgresql"
            insert = pg_insert if pg else sqlite_insert
            now = (
                await session.scalar(select(func.clock_timestamp()))
                if pg
                else datetime.now(UTC)
            )
            task = await session.scalar(
                insert(TaskRequest)
                .values(
                    task_id=task_id,
                    owner_token_id=owner,
                    request_digest=digest,
                    dispatch_id=dispatch_id,
                    check_after=now
                    + timedelta(seconds=self.settings.actor_queue_timeout_seconds + 30),
                )
                .on_conflict_do_nothing(index_elements=["task_id"])
                .returning(TaskRequest)
            )
            if task is None:
                existing = await self._lookup(session, owner, task_id, digest)
                if existing is None:
                    raise TaskError(503, "STORAGE_UNAVAILABLE")
                return existing, None, None
            if await session.get(Invocation, task_id):
                raise TaskError(409, "TASK_ID_CONFLICT")
            repo = PlatformRepository(session)
            target, data = await self._validate(
                session, service, endpoint, payload, method
            )
            task.service_name, task.revision = service, target.revision
            if (
                target.grpc
                and target.grpc.get("generated")
                and "grpc" in target.io_type
            ):
                task.submit_method, task.result_method = methods(
                    target.grpc["service"], target.grpc["method"]
                )
                task.contract_id = await session.scalar(
                    select(RevisionContract.contract_id).where(
                        RevisionContract.revision_id == target.revision_id
                    )
                )
                if method and task.contract_id != contract[0]:
                    raise TaskError(409, "CONTRACT_CHANGED")
            call = await repo.begin_invocation(
                target, transport="GRPC" if method else "REST", task_id=task_id
            )
            return info(task, call), replace(target, async_task=True), data
