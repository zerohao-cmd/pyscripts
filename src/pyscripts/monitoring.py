"""Read-only, demand-driven runtime snapshots. Never used for admission or retirement."""

from __future__ import annotations

import asyncio
import logging
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel, Field
from ray.exceptions import RayError
from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from pyscripts.models import (
    Invocation,
    InvocationExecution,
    InvocationStatus,
    Revision,
    RevisionRuntimeProfile,
    RuntimeProfileVersion,
    Service,
    ServiceConfigVersion,
    ServiceRelease,
    ServiceStatus,
    TaskRequest,
)
from pyscripts.runtime.router import VersionKey
from pyscripts.runtime.target import manifest_timeout

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/admin")
INFLIGHT = (InvocationStatus.ACCEPTED, InvocationStatus.RUNNING)
CACHE_SECONDS = 5
RAY_TIMEOUT = 1.5


class LoadedCode(BaseModel):
    service: str
    revision: str
    replicas: int


class PoolSample(BaseModel):
    sampled_at: datetime
    runtime_profile: str
    worker_pool: str
    total_actors: int
    creating_actors: int
    hot_actors: int
    warm_actors: int
    draining_actors: int
    active_io: int
    max_io_capacity: int
    loaded: list[LoadedCode]


class ActivityTimes(BaseModel):
    queued: int = 0
    running: int = 0
    longest_queue_seconds: float = 0


class EndpointActivity(ActivityTimes):
    endpoint_id: str
    transport: str
    count: int
    longest_seconds: float
    timeout_seconds: float


class VersionActivity(ActivityTimes):
    revision_id: UUID
    revision: str
    config_version_id: UUID | None
    config_version: int | None
    runtime_profile_version_id: UUID | None
    runtime_profile: str
    state: Literal["CURRENT", "DRAINING", "DRAINED", "UNKNOWN", "STOPPED"]
    incoming: int = 0
    cross_service: int | None
    pinned_roots: int | None
    longest_seconds: float = 0
    endpoints: list[EndpointActivity] = Field(default_factory=list)


class ServiceSummary(ActivityTimes):
    service_id: UUID
    service: str
    incoming: int = 0
    cross_service: int | None
    pinned_roots: int | None
    active_versions: int = 0
    draining_versions: int = 0
    longest_seconds: float = 0


class Sample(BaseModel):
    sampled_at: datetime
    router_available: bool


class DispatcherHealth(BaseModel):
    healthy: bool
    storage_enabled: bool
    submission_enabled: bool
    cleanup_healthy: bool
    last_dispatch_at: datetime | None
    last_success: dict[str, datetime]
    failures: dict[str, int]


class Overview(Sample):
    needs_reconciliation: int = 0
    dispatcher: DispatcherHealth | None = None
    services: list[ServiceSummary]
    pools: list[PoolSample]
    pool_interval_seconds: float


class ServiceRuntime(Sample):
    summary: ServiceSummary
    versions: list[VersionActivity]


class LiveCall(BaseModel):
    id: UUID
    root_id: UUID
    endpoint_id: str
    transport: str
    status: str
    started_at: datetime
    revision_id: UUID
    config_version_id: UUID | None
    runtime_profile_version_id: UUID | None


@dataclass
class Snapshot:
    overview: Overview
    services: dict[UUID, ServiceRuntime]


def _utc(value: datetime) -> datetime:
    # SQLite timestamps are naive, PostgreSQL returns an aware timestamp.
    return value if value.tzinfo else value.replace(tzinfo=UTC)


async def _bindings(session: AsyncSession):
    # The immediately preceding release remains visible after it drains. Older
    # combinations are added below for as long as they have calls or pins.
    previous = (
        select(ServiceRelease.id)
        .where(ServiceRelease.service_id == Service.id)
        .order_by(ServiceRelease.version.desc())
        .offset(1)
        .limit(1)
        .correlate(Service)
        .scalar_subquery()
    )
    return (
        await session.execute(
            select(
                Service.id,
                Service.name,
                Service.status,
                Service.active_revision_id,
                Service.active_config_version_id,
                RevisionRuntimeProfile.runtime_profile_version_id,
                ServiceRelease.revision_id,
                ServiceRelease.config_version_id,
                ServiceRelease.runtime_profile_version_id,
            )
            .outerjoin(
                RevisionRuntimeProfile,
                RevisionRuntimeProfile.revision_id == Service.active_revision_id,
            )
            .outerjoin(ServiceRelease, ServiceRelease.id == previous)
            .order_by(Service.name)
        )
    ).all()


async def _incoming(session: AsyncSession):
    columns = (
        Invocation.service_id,
        Invocation.revision_id,
        InvocationExecution.config_version_id,
        InvocationExecution.runtime_profile_version_id,
        Invocation.endpoint_id,
        Invocation.transport,
    )
    rows = await session.execute(
        select(
            *columns,
            func.count(),
            func.min(func.coalesce(Invocation.started_at, Invocation.created_at)).filter(
                Invocation.status == InvocationStatus.RUNNING
            ),
            func.count().filter(Invocation.status == InvocationStatus.ACCEPTED),
            func.min(Invocation.created_at).filter(Invocation.status == InvocationStatus.ACCEPTED),
        )
        .select_from(Invocation)
        .outerjoin(
            InvocationExecution, InvocationExecution.invocation_id == Invocation.id
        )
        .where(Invocation.status.in_(INFLIGHT))
        .group_by(*columns)
    )
    return [
        (
            VersionKey(*row[:4]),
            row.endpoint_id,
            row.transport or "LEGACY",
            row[-4],
            _utc(row[-3]).timestamp() if row[-3] else None,
            row[-2],
            _utc(row[-1]).timestamp() if row[-1] else None,
        )
        for row in rows
    ]


async def _metadata(session: AsyncSession, keys: set[VersionKey], busy: set[UUID]):
    # Batched scalar projections, never ORM-load configuration values, logs,
    # traces, artifact links or environment installation credentials.
    revision_ids = {key.revision_id for key in keys}
    revisions = {
        rid: (revision, profile)
        for rid, revision, profile in await session.execute(
            select(Revision.id, Revision.revision, Revision.runtime_profile).where(
                Revision.id.in_(revision_ids)
            )
        )
    }
    config_ids = {k.config_version_id for k in keys if k.config_version_id}
    configs = {}
    if config_ids:
        rows = await session.execute(
            select(ServiceConfigVersion.id, ServiceConfigVersion.version).where(
                ServiceConfigVersion.id.in_(config_ids)
            )
        )
        configs = dict(rows.all())
    profile_ids = {
        k.runtime_profile_version_id for k in keys if k.runtime_profile_version_id
    }
    profiles = {}
    if profile_ids:
        rows = await session.execute(
            select(RuntimeProfileVersion.id, RuntimeProfileVersion.profile_ref).where(
                RuntimeProfileVersion.id.in_(profile_ids)
            )
        )
        profiles = dict(rows.all())
    timeouts = {}
    if busy:
        for rid, endpoints in await session.execute(
            select(Revision.id, Revision.manifest["endpoints"]).where(
                Revision.id.in_(busy)
            )
        ):
            for endpoint in endpoints or []:
                timeouts[rid, endpoint["id"]] = manifest_timeout(endpoint)
    return revisions, configs, profiles, timeouts


class RuntimeMonitor:
    """One short-lived snapshot per gateway, shared by every admin view."""

    def __init__(self, sessions, scheduler, settings):
        self.sessions = sessions
        self.scheduler = scheduler
        self.settings = settings
        self._lock = asyncio.Lock()
        self._snapshot: Snapshot | None = None
        self._expires = 0.0

    async def snapshot(self) -> Snapshot:
        async with self._lock:
            if time.monotonic() >= self._expires:
                try:
                    async with asyncio.timeout(5):
                        self._snapshot = await self._collect()
                except (
                    SQLAlchemyError,
                    TimeoutError,
                    ValueError,
                    TypeError,
                    KeyError,
                ) as exc:
                    logger.warning(
                        "Runtime snapshot unavailable (%s)", type(exc).__name__
                    )
                    self._snapshot = None
                # Cache failures too, so a burst of clients cannot retry in series.
                self._expires = time.monotonic() + CACHE_SECONDS
            if self._snapshot is None:
                raise HTTPException(503, "Runtime snapshot unavailable")
            return self._snapshot

    async def _collect(self) -> Snapshot:
        available = True
        try:
            async with asyncio.timeout(RAY_TIMEOUT):
                remote = await self.scheduler.monitor()
                pools = [PoolSample.model_validate(pool) for pool in remote["pools"]]
        except (
            RayError,
            TimeoutError,
            RuntimeError,
            ValueError,
            AttributeError,
        ) as exc:
            logger.warning("Runtime router unavailable (%s)", type(exc).__name__)
            remote = {"calls": [], "pins": {}}
            available = False
            pools = []

        groups = defaultdict(list)
        async with self.sessions() as session:
            bindings = await _bindings(session)
            pending = await session.scalar(
                select(func.count()).select_from(TaskRequest)
                .where(TaskRequest.needs_reconciliation.is_(True))
            )
            calls = await _incoming(session)
            for key, endpoint, count, started in remote["calls"]:
                calls.append((key, endpoint, "SERVICE", count, started, 0, None))
            for key, endpoint, transport, count, started, queued, waiting in calls:
                groups[key].append((endpoint, transport, count, started, queued, waiting))
            current = {}
            versions = defaultdict(dict)
            for sid, _, _, rid, cid, pid, prev_rid, prev_cid, prev_pid in bindings:
                if rid:
                    current[sid] = VersionKey(sid, rid, cid, pid)
                    versions[sid][current[sid]] = None
                if prev_rid:
                    versions[sid][VersionKey(sid, prev_rid, prev_cid, prev_pid)] = None
            for key in (*groups, *remote["pins"]):
                versions[key.service_id][key] = None
            keys = {key for entries in versions.values() for key in entries}
            revisions, configs, profiles, timeouts = await _metadata(
                session, keys, {key.revision_id for key in groups}
            )

        now = datetime.now(UTC)
        services = {}
        for sid, name, status, *_ in bindings:
            summary = ServiceSummary(
                service_id=sid,
                service=name,
                cross_service=0 if available else None,
                pinned_roots=0 if available else None,
            )
            rows = []
            for key in versions[sid]:
                rid = key.revision_id
                revision, profile = revisions.get(rid, ("—", "—"))
                pins = remote["pins"].get(key, 0) if available else None
                endpoints = [
                    EndpointActivity(
                        endpoint_id=endpoint,
                        transport=transport,
                        count=count,
                        longest_seconds=max(0, now.timestamp() - started) if started else 0,
                        queued=queued,
                        running=count - queued,
                        longest_queue_seconds=max(0, now.timestamp() - waiting) if waiting else 0,
                        timeout_seconds=timeouts.get((rid, endpoint))
                        or self.settings.invocation_timeout_seconds,
                    )
                    for endpoint, transport, count, started, queued, waiting in groups[key]
                ]
                incoming = sum(e.count for e in endpoints if e.transport != "SERVICE")
                cross = sum(e.count for e in endpoints if e.transport == "SERVICE")
                longest = max((e.longest_seconds for e in endpoints), default=0)
                selected = current.get(sid) == key
                if selected and status == ServiceStatus.ACTIVE:
                    state = "CURRENT"
                elif incoming or cross or pins:
                    state = "DRAINING"
                    summary.draining_versions += 1
                elif not available:
                    state = "UNKNOWN"
                else:
                    state = "STOPPED" if selected else "DRAINED"
                queued = sum(e.queued for e in endpoints)
                longest_wait = max((e.longest_queue_seconds for e in endpoints), default=0)
                summary.incoming += incoming
                summary.queued += queued
                summary.running += incoming - queued
                summary.longest_queue_seconds = max(summary.longest_queue_seconds, longest_wait)
                summary.longest_seconds = max(summary.longest_seconds, longest)
                if incoming or cross:
                    summary.active_versions += 1
                if available:
                    summary.cross_service = (summary.cross_service or 0) + cross
                    summary.pinned_roots = (summary.pinned_roots or 0) + (pins or 0)
                rows.append(
                    VersionActivity(
                        revision_id=rid,
                        revision=revision,
                        config_version_id=key.config_version_id,
                        config_version=configs.get(key.config_version_id),
                        runtime_profile_version_id=key.runtime_profile_version_id,
                        runtime_profile=profiles.get(
                            key.runtime_profile_version_id, profile
                        ),
                        state=state,
                        incoming=incoming,
                        queued=queued,
                        running=incoming - queued,
                        longest_queue_seconds=longest_wait,
                        cross_service=cross if available else None,
                        pinned_roots=pins,
                        longest_seconds=longest,
                        endpoints=endpoints,
                    )
                )
            services[sid] = ServiceRuntime(
                sampled_at=now,
                router_available=available,
                summary=summary,
                versions=rows,
            )
        overview = Overview(
            needs_reconciliation=pending,
            sampled_at=now,
            router_available=available,
            services=[item.summary for item in services.values()],
            pools=pools,
            pool_interval_seconds=self.settings.actor_reaper_interval_seconds,
        )
        return Snapshot(overview, services)


@router.get("/runtime/overview")
async def overview(request: Request) -> Overview:
    snapshot = await request.app.state.monitor.snapshot()
    health = DispatcherHealth(**request.app.state.task_dispatcher.metrics())
    return snapshot.overview.model_copy(update={"dispatcher": health})


@router.get("/services/{service_id}/runtime")
async def service_runtime(request: Request, service_id: UUID) -> ServiceRuntime:
    snapshot = await request.app.state.monitor.snapshot()
    if service_id not in snapshot.services:
        raise HTTPException(404, "Service not found in runtime snapshot")
    return snapshot.services[service_id]


@router.get("/services/{service_id}/runtime/invocations")
async def inflight_calls(
    request: Request,
    service_id: UUID,
    revision_id: UUID | None = None,
    config_version_id: UUID | None = None,
    runtime_profile_version_id: UUID | None = None,
    endpoint_id: str | None = None,
    transport: Literal["REST", "GRPC", "SERVICE", "LEGACY"] | None = None,
    offset: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=100),
) -> list[LiveCall]:
    """On-demand drill-down. A revision selects its exact config and runtime binding."""
    monitor = request.app.state.monitor
    if transport == "SERVICE":
        if not revision_id or not endpoint_id:
            raise HTTPException(422, "Specify the service call version and endpoint")
        key = VersionKey(
            service_id, revision_id, config_version_id, runtime_profile_version_id
        )
        try:
            async with asyncio.timeout(RAY_TIMEOUT):
                calls = await monitor.scheduler.monitor_calls(
                    key, endpoint_id, offset, limit
                )
        except (
            RayError,
            TimeoutError,
            RuntimeError,
            ValueError,
            AttributeError,
        ) as exc:
            raise HTTPException(503, "Service calls unavailable") from exc
        return [
            LiveCall(
                id=call_id,
                root_id=root,
                started_at=datetime.fromtimestamp(started, UTC),
                endpoint_id=endpoint_id,
                transport=transport,
                status="RUNNING",
                revision_id=revision_id,
                config_version_id=config_version_id,
                runtime_profile_version_id=runtime_profile_version_id,
            )
            for call_id, root, started in calls
        ]

    query = (
        select(
            Invocation.id,
            Invocation.revision_id,
            Invocation.endpoint_id,
            Invocation.transport,
            Invocation.status,
            Invocation.started_at,
            Invocation.created_at,
            InvocationExecution.config_version_id,
            InvocationExecution.runtime_profile_version_id,
        )
        .outerjoin(
            InvocationExecution, InvocationExecution.invocation_id == Invocation.id
        )
        .where(Invocation.service_id == service_id, Invocation.status.in_(INFLIGHT))
    )
    if revision_id:
        query = query.where(Invocation.revision_id == revision_id)
    if revision_id or config_version_id:
        query = query.where(InvocationExecution.config_version_id == config_version_id)
    if revision_id or runtime_profile_version_id:
        query = query.where(
            InvocationExecution.runtime_profile_version_id == runtime_profile_version_id
        )
    if endpoint_id:
        query = query.where(Invocation.endpoint_id == endpoint_id)
    if transport:
        query = query.where(
            Invocation.transport == (None if transport == "LEGACY" else transport)
        )
    async with monitor.sessions() as session:
        rows = await session.execute(
            query.order_by(Invocation.created_at, Invocation.id)
            .offset(offset)
            .limit(limit)
        )
        return [
            LiveCall(
                id=row.id,
                root_id=row.id,
                endpoint_id=row.endpoint_id,
                transport=row.transport or "LEGACY",
                status=row.status.value,
                started_at=_utc(row.started_at or row.created_at),
                revision_id=row.revision_id,
                config_version_id=row.config_version_id,
                runtime_profile_version_id=row.runtime_profile_version_id,
            )
            for row in rows
        ]
