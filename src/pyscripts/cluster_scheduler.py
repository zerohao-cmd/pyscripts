"""Gateway-side control of the Ray scheduler. Child calls never enter this module."""

from __future__ import annotations

import asyncio
import logging
import secrets
import time
import uuid
from contextlib import asynccontextmanager, contextmanager
from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import ray
from anyio import CancelScope
from ray.exceptions import ActorDiedError, RayError, RayTaskError
from sqlalchemy import update
from sqlalchemy.exc import SQLAlchemyError

from pyscripts import ray_client
from pyscripts.db import session_scope
from pyscripts.models import InvocationExecution
from pyscripts.runtime.directory import CancellationUnconfirmed, ProfilePoolScheduler
from pyscripts.runtime.output import trace_metadata
from pyscripts.runtime.profiles import RuntimeProfileValidationError
from pyscripts.runtime.router import Registry, RouterActor, VersionKey
from pyscripts.runtime.target import ResolvedEndpoint
from pyscripts.storage import ArtifactStoreError

logger = logging.getLogger(__name__)
ROUTE_LEASE_SECONDS = 30


def _wire_id(value: uuid.UUID | None) -> uuid.UUID | None:
    # asyncpg UUIDs pass isinstance(value, uuid.UUID), but their pickle imports
    # asyncpg on the Ray Head before a task can even select its runtime_env.
    if value is None or type(value) is uuid.UUID:
        return value
    return uuid.UUID(bytes=value.bytes)


class RouterUnavailable(RuntimeError):
    """The current Ray job cannot acknowledge scheduler operations."""


class ClusterScheduler(ProfilePoolScheduler):
    """Own one Ray router for the gateway job, including its pool and admission state."""

    def __init__(self, settings, artifact_store, session_factory):
        super().__init__(settings, artifact_store)
        self._sessions = session_factory
        self._owner = secrets.token_urlsafe(32)
        self._router = None
        self._lock = asyncio.Lock()
        self._registry = Registry({}, set(), 0)
        self._required = False
        self._generation = None
        self._reset_generation = None
        self._ready_until = 0.0

    def start(self) -> None:
        # The periodic route publisher establishes the external connection,
        # even without traffic. Keep embedded/local development lazy.
        self._required = self.settings.ray_address not in ("auto", "local")

    def _connected(self) -> bool:
        return (
            self._router is not None
            and self._generation == ray_client.connection_generation()
            and ray.is_initialized()
        )

    def ready(self) -> bool:
        return not self._required or (
            self._connected() and time.monotonic() < self._ready_until
        )

    def _invalidate(self, router, *, reset_client=False) -> None:
        # A delayed failure from an older job must not break its replacement.
        if router is self._router:
            self._ready_until = 0.0
            self._router = None
            if reset_client:
                self._reset_generation = self._generation

    @contextmanager
    def _rpc(self, router):
        # Ray Client can fail synchronously in .remote() or while awaiting the
        # reference. In either case only future calls may use a new router.
        try:
            yield
        except ActorDiedError as exc:
            self._invalidate(router)
            raise RouterUnavailable("Ray router stopped") from exc
        except Exception as exc:
            disconnected = not ray.is_initialized() or (
                not isinstance(exc, RayTaskError)
                and (
                    isinstance(exc, ConnectionError)
                    or str(exc).startswith("Ray Client is not connected")
                )
            )
            if not disconnected:
                raise
            self._invalidate(router, reset_client=True)
            raise RouterUnavailable("Ray client disconnected") from exc

    async def close(self) -> None:
        if self._connected():
            router = self._router
            try:
                try:
                    async with asyncio.timeout(10):
                        await router.close.remote(self._owner)
                finally:
                    if self._connected():
                        ray.kill(router, no_restart=True)
            except Exception:
                logger.exception("Ray service router did not drain cleanly")
        self._router = None
        self._ready_until = 0.0

    async def _connect(self):
        self._required = True
        async with self._lock:
            if not self._connected():
                self._invalidate(self._router)
                await ray_client.ensure_ray(
                    self.settings, reset_generation=self._reset_generation
                )
                self._generation = ray_client.connection_generation()
                self._reset_generation = None
                settings = self.settings
                # Do not serialize the gateway settings, DB or storage credentials.
                worker = SimpleNamespace(
                    **{
                        key: value
                        for key, value in settings.model_dump().items()
                        if key.startswith(("actor_", "compute_", "invocation_"))
                        or key
                        in {
                            "capture_stderr",
                            "ray_namespace",
                            "ray_worker_pool_label_key",
                            "ray_node_id_label_key",
                            "ray_use_label_selector",
                        }
                    }
                )
                with self._rpc(None):
                    self._router = RouterActor.options(
                        name=f"pyscripts-service-router-{uuid.uuid4().hex}",
                        namespace=settings.ray_namespace,
                    ).remote(worker, self._owner, self._registry)
            return self._router

    def _existing(self):
        if self._required and not self._connected():
            raise RouterUnavailable("Ray router is reconnecting")
        return self._router

    def _prepare(self, target: ResolvedEndpoint) -> ResolvedEndpoint:
        profile = self._register_profile(target)
        return replace(
            target,
            service_id=_wire_id(target.service_id),
            revision_id=_wire_id(target.revision_id),
            runtime_profile_version_id=_wire_id(target.runtime_profile_version_id),
            config_version_id=_wire_id(target.config_version_id),
            artifact_uri=self.artifact_store.distribution_uri(target.artifact_uri),
            runtime_env=profile.runtime_env,
            pip_source="default",
            pip_index_url=None,
        )

    async def publish_routes(self, routes, grants) -> None:
        prepared = {}
        for target in routes:
            try:
                route = self._prepare(target)
            except (ArtifactStoreError, RuntimeProfileValidationError):
                # A missing key or package index must not block unrelated services.
                logger.warning(
                    "Cannot prepare service route %s/%s",
                    target.service_name,
                    target.endpoint_id,
                )
                continue
            prepared.setdefault(target.service_name, {})[target.endpoint_id] = route
        permissions = {
            (_wire_id(caller), _wire_id(service), endpoint)
            for caller, service, endpoint in grants
        }
        registry = Registry(prepared, permissions, time.time() + ROUTE_LEASE_SECONDS)
        self._registry = registry
        if not self._required:
            return
        # PlatformRoutes serializes publications. The acknowledgement doubles
        # as a heartbeat, so HTTP probes do not enqueue more Ray work.
        expires = time.monotonic() + ROUTE_LEASE_SECONDS
        router = await self._connect()
        try:
            async with asyncio.timeout(5):
                with self._rpc(router):
                    await router.publish.remote(self._owner, registry)
        except Exception:
            if self._router is router:
                self._ready_until = 0.0
            raise
        if self._router is router:
            self._ready_until = expires

    async def actor_pool_statuses(self) -> list[dict[str, Any]]:
        if not self._profiles and self._router is None:
            return []
        router = await self._connect()
        with self._rpc(router):
            return await router.status.remote(
                self._owner, list(self._profiles.values())
            )

    async def monitor(self) -> dict:
        # A dashboard read must not start Ray or create actors on an idle system.
        router = self._existing()
        if router is None:
            return {"pins": {}, "calls": [], "pools": []}
        with self._rpc(router):
            return await router.monitor.remote(self._owner)

    async def monitor_calls(
        self, key: VersionKey, endpoint: str, offset: int, limit: int
    ) -> list[tuple]:
        router = self._existing()
        if router is None:
            return []
        key = VersionKey(*(_wire_id(value) for value in key))
        with self._rpc(router):
            return await router.monitor_calls.remote(
                self._owner, key, endpoint, offset, limit
            )

    async def retire_profile(
        self, environment_digest: str, timeout_seconds: float = 300.0
    ) -> bool:
        router = await self._connect()
        with self._rpc(router):
            drained = await router.retire.remote(
                self._owner, environment_digest, timeout_seconds
            )
        if drained:
            self._profiles.pop(environment_digest, None)
        return drained

    async def in_use(self, service_id: uuid.UUID) -> bool:
        router = self._existing()
        if router is None:
            return False
        with self._rpc(router):
            return await router.in_use.remote(self._owner, _wire_id(service_id))

    async def _save_cancelled_trace(self, request_id, trace) -> None:
        # Cancellation has no ExecutionOutcome to persist with the regular logs.
        if not trace:
            return
        try:
            async with session_scope(self._sessions) as session:
                await session.execute(
                    update(InvocationExecution)
                    .where(InvocationExecution.invocation_id == request_id)
                    .values(service_calls=trace_metadata(trace))
                )
        except SQLAlchemyError:
            # Do not mask cancellation or log SQL parameters.
            logger.error("Could not save service call trace for %s", request_id)

    @asynccontextmanager
    async def task_admission(self, target, request_id, payload):
        prepared = self._prepare(target)
        key = _wire_id(request_id)
        router = await self._connect()
        with self._rpc(router):
            async with asyncio.timeout(self.settings.actor_queue_timeout_seconds + 5):
                ticket = await router.admit.remote(self._owner, prepared, key)
                # An embedded router is created lazily with the last published
                # registry. A successful admission confirms its initial startup.
                if self.settings.ray_address in ("auto", "local") and router is self._router:
                    self._ready_until = time.monotonic() + max(0, self._registry.expires_at - time.time())
        consumed = False

        async def execute(accepted):
            nonlocal consumed
            consumed = True
            return await self._execute(
                prepared, key, payload, isinstance(payload, bytes), reservation=(router, ticket, accepted)
            )

        try:
            yield execute
        finally:
            if not consumed:
                try:
                    async with asyncio.timeout(3):
                        await router.release.remote(self._owner, ticket)
                except (RayError, TimeoutError, RuntimeError, ValueError):
                    logger.warning("Task reservation will expire for %s", key)

    async def _execute(self, target, request_id, payload, grpc, reservation=None):
        deadline = time.time() + target.timeout_seconds(
            self.settings.invocation_timeout_seconds
        )
        if reservation:
            router, ticket, accepted = reservation
        else:
            target = self._prepare(target)
            request_id = _wire_id(request_id)
            router = await self._connect()
        ref = None
        try:
            with self._rpc(router):
                if reservation:
                    async with asyncio.timeout(10):
                        await router.execute_reserved.remote(self._owner, ticket, payload, grpc, deadline)
                    accepted()
                    ref = router.wait_result.remote(self._owner, ticket)
                else:
                    ref = router.execute.remote(
                        self._owner, target, request_id, payload, grpc, deadline
                    )
                result, trace = await ref
        except asyncio.CancelledError:
            confirmed = False
            with CancelScope(shield=True):
                try:
                    async with asyncio.timeout(5):
                        if router is not self._existing():
                            raise RouterUnavailable(
                                "Ray job changed during cancellation"
                            )
                        with self._rpc(router):
                            trace = await router.cancel.remote(self._owner, request_id)
                            confirmed = trace is not None
                            if trace is None and ref is not None:
                                ray.cancel(ref, recursive=False)
                        await self._save_cancelled_trace(request_id, trace)
                except (RayError, TimeoutError, RuntimeError, ValueError):
                    logger.warning("Could not confirm cancellation of %s", request_id)
            if target.async_task and not confirmed:
                raise CancellationUnconfirmed("Ray cancellation unconfirmed") from None
            raise
        return replace(result, service_calls=trace) if trace else result

    async def execute(self, target, request_id, params):
        return await self._execute(target, request_id, params, False)

    async def execute_grpc(self, target, request_id, payload):
        return await self._execute(target, request_id, payload, True)
