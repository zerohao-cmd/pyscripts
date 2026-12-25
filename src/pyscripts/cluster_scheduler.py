"""Gateway-side control of the Ray scheduler. Child calls never enter this module."""

from __future__ import annotations

import asyncio
import logging
import secrets
import time
import uuid
from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import ray
from anyio import CancelScope
from ray.exceptions import ActorDiedError, RayActorError, RayError
from sqlalchemy import update
from sqlalchemy.exc import SQLAlchemyError

from pyscripts.db import session_scope
from pyscripts.models import InvocationExecution
from pyscripts.runtime.directory import ProfilePoolScheduler
from pyscripts.runtime.profiles import RuntimeProfileValidationError
from pyscripts.runtime.router import Registry, RouterActor, VersionKey
from pyscripts.runtime.target import ResolvedEndpoint
from pyscripts.storage import ArtifactStoreError

logger = logging.getLogger(__name__)


class ClusterScheduler(ProfilePoolScheduler):
    """Own one Ray router for the gateway job, including its pool and admission state."""

    def __init__(self, settings, artifact_store, session_factory):
        super().__init__(settings, artifact_store)
        self._sessions = session_factory
        self._owner = secrets.token_urlsafe(32)
        self._router = None
        self._lock = asyncio.Lock()
        self._registry = Registry({}, set(), 0)

    def start(self) -> None:
        # Lazy connection. The reaper runs in Ray, on the same loop as admission.
        pass

    async def close(self) -> None:
        router, self._router = self._router, None
        if router is not None and ray.is_initialized():
            try:
                async with asyncio.timeout(10):
                    await router.close.remote(self._owner)
            except (TimeoutError, RayActorError):
                logger.warning("Ray service router did not drain cleanly")
            finally:
                ray.kill(router, no_restart=True)

    async def _connect(self):
        await self._ensure_ray()
        async with self._lock:
            if self._router is None:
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
                self._router = RouterActor.options(
                    name=f"pyscripts-service-router-{uuid.uuid4().hex}",
                    namespace=settings.ray_namespace,
                ).remote(worker, self._owner, self._registry)
            return self._router

    async def _wait(self, router, ref):
        try:
            return await ref
        except ActorDiedError:
            if self._router is router:
                self._router = None
            # Never replay an execution after an ambiguous failure.
            raise

    def _prepare(self, target: ResolvedEndpoint) -> ResolvedEndpoint:
        profile = self._register_profile(target)
        return replace(
            target,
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
        async with self._lock:
            self._registry = Registry(prepared, grants, time.time() + 30)
            router = self._router
            if router is not None:
                async with asyncio.timeout(5):
                    try:
                        await self._wait(
                            router, router.publish.remote(self._owner, self._registry)
                        )
                    except ActorDiedError:
                        # The next execution will create a router from this snapshot.
                        logger.warning(
                            "Ray service router stopped before route publication"
                        )

    async def actor_pool_statuses(self) -> list[dict[str, Any]]:
        if not self._profiles and self._router is None:
            return []
        router = await self._connect()
        return await self._wait(
            router, router.status.remote(self._owner, list(self._profiles.values()))
        )

    async def monitor(self) -> dict:
        # A dashboard read must not start Ray or create actors on an idle system.
        router = self._router
        if router is None:
            return {"pins": {}, "calls": [], "pools": []}
        return await self._wait(router, router.monitor.remote(self._owner))

    async def monitor_calls(
        self, key: VersionKey, endpoint: str, offset: int, limit: int
    ) -> list[tuple]:
        router = self._router
        if router is None:
            return []
        return await self._wait(
            router,
            router.monitor_calls.remote(self._owner, key, endpoint, offset, limit),
        )

    async def retire_profile(
        self, environment_digest: str, timeout_seconds: float = 300.0
    ) -> bool:
        router = await self._connect()
        drained = await self._wait(
            router,
            router.retire.remote(self._owner, environment_digest, timeout_seconds),
        )
        if drained:
            self._profiles.pop(environment_digest, None)
        return drained

    async def in_use(self, service_id: uuid.UUID) -> bool:
        router = self._router
        return router is not None and await self._wait(
            router, router.in_use.remote(self._owner, service_id)
        )

    async def _save_cancelled_trace(self, request_id, trace) -> None:
        # Cancellation has no ExecutionOutcome to persist with the regular logs.
        if not trace:
            return
        try:
            async with session_scope(self._sessions) as session:
                await session.execute(
                    update(InvocationExecution)
                    .where(InvocationExecution.invocation_id == request_id)
                    .values(service_calls=trace)
                )
        except SQLAlchemyError:
            # Do not mask cancellation or log SQL parameters.
            logger.error("Could not save service call trace for %s", request_id)

    async def _execute(self, target, request_id, payload, grpc):
        deadline = time.time() + target.timeout_seconds(self.settings.invocation_timeout_seconds)
        router = await self._connect()
        ref = router.execute.remote(
            self._owner, self._prepare(target), request_id, payload, grpc, deadline
        )
        try:
            result, trace = await self._wait(router, ref)
        except asyncio.CancelledError:
            with CancelScope(shield=True):
                try:
                    async with asyncio.timeout(5):
                        trace = await router.cancel.remote(self._owner, request_id)
                        if trace is None:
                            ray.cancel(ref, recursive=False)
                        await self._save_cancelled_trace(request_id, trace)
                except (RayError, TimeoutError, RuntimeError, ValueError):
                    logger.warning("Could not confirm cancellation of %s", request_id)
            raise
        return replace(result, service_calls=trace) if trace else result

    async def execute(self, target, request_id, params):
        return await self._execute(target, request_id, params, False)

    async def execute_grpc(self, target, request_id, payload):
        return await self._execute(target, request_id, payload, True)
