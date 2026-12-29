"""Cluster-local execution and service discovery. No DB, S3 or gateway client."""

from __future__ import annotations

import asyncio
import logging
import secrets
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from itertools import islice
from typing import Any, NamedTuple

import ray

from pyscripts.contracts.validation import ContractValidationError, validate_native
from pyscripts.runtime.directory import (
    PoolOverloadedError,
    ProfilePoolScheduler,
    TaskSlot,
)
from pyscripts.runtime.loader import EndpointDefinition
from pyscripts.runtime.output import ExecutionOutcome
from pyscripts.runtime.target import ResolvedEndpoint, ServiceDispatch, ServiceReply

logger = logging.getLogger(__name__)

MAX_DEPTH = 16
MAX_SERVICE_DEPTH = 8
MAX_CALLS = 1024


class VersionKey(NamedTuple):
    service_id: uuid.UUID
    revision_id: uuid.UUID
    config_version_id: uuid.UUID | None
    runtime_profile_version_id: uuid.UUID | None

    @classmethod
    def of(cls, target: ResolvedEndpoint) -> VersionKey:
        return cls(
            target.service_id,
            target.revision_id,
            target.config_version_id,
            target.runtime_profile_version_id,
        )


@dataclass(frozen=True)
class Registry:
    routes: dict[str, dict[str, ResolvedEndpoint]]
    grants: set[tuple[uuid.UUID, uuid.UUID, str]]
    expires_at: float


@dataclass
class _Root:
    deadline: float
    task: asyncio.Task
    request_id: uuid.UUID
    pinned: dict[str, dict[str, ResolvedEndpoint]] = field(default_factory=dict)
    pin_keys: list[VersionKey] = field(default_factory=list)
    trace: list[dict] = field(default_factory=list)


@dataclass
class _Caller:
    root: _Root
    request_id: uuid.UUID
    path: tuple[uuid.UUID, ...]
    depth: int
    deadline: float
    children: set[asyncio.Task] = field(default_factory=set)


class _SignedArtifacts:
    @staticmethod
    def distribution_uri(uri: str) -> str:
        # The gateway signs links when publishing routes, never sends store keys.
        return uri


def _arguments(
    spec: EndpointDefinition,
    target: ResolvedEndpoint,
    args: tuple,
    kwargs: dict[str, Any],
) -> dict[str, Any]:
    order = target.parameter_order
    if len(args) > len(order) or kwargs.keys() & set(order[: len(args)]):
        raise TypeError("invalid positional arguments")
    values = {**dict(zip(order, args, strict=False)), **kwargs}
    required = spec.parameters.keys() - set(target.optional_parameters)
    if not required <= values.keys() <= spec.parameters.keys():
        raise TypeError("parameter names differ from target contract")
    for name, value in values.items():
        validate_native(value, spec.parameters[name], ("params", name))
    return values


class ServiceRouter:
    """One scheduler for ingress and nested calls, with a replaceable route snapshot."""

    def __init__(self, settings: Any, owner: str, registry: Registry):
        self.owner = owner
        self.registry = registry
        self.scheduler = ProfilePoolScheduler(settings, _SignedArtifacts())
        self.scheduler.start()
        self.reservations: dict[str, tuple[ResolvedEndpoint, uuid.UUID, TaskSlot, asyncio.TimerHandle]] = {}
        self.results: dict[str, asyncio.Task] = {}
        self.roots: dict[uuid.UUID, _Root] = {}
        self.callers: dict[str, _Caller] = {}
        # Only scalar identifiers and timestamps. Never export routes, call
        # arguments, traces, signed URLs or configuration snapshots.
        self.pins: Counter[VersionKey] = Counter()
        self.inflight: dict[
            tuple[VersionKey, str], dict[uuid.UUID, tuple[uuid.UUID, float]]
        ] = {}
        self.invocation_timeout_seconds = settings.invocation_timeout_seconds
        self.retiring: set[str] = set()

    def _check_owner(self, owner: str) -> None:
        if not secrets.compare_digest(owner, self.owner):
            raise PermissionError("scheduler control access denied")

    async def publish(self, owner: str, registry: Registry) -> None:
        self._check_owner(owner)
        if registry.expires_at >= self.registry.expires_at:
            self.registry = registry

    async def status(self, owner: str, profiles: list) -> list[dict]:
        self._check_owner(owner)
        for profile in profiles:
            self.scheduler.register_runtime_profile(
                environment_digest=profile.key,
                profile_ref=profile.profile_ref,
                worker_pool=profile.worker_pool,
                runtime_env=profile.runtime_env,
            )
        return await self.scheduler.actor_pool_statuses()

    async def monitor(self, owner: str) -> dict:
        self._check_owner(owner)
        # Insertion order gives the oldest outstanding call, including when
        # siblings finish out of order. No actor discovery on a monitor read.
        return {
            "pins": dict(self.pins),
            "calls": [
                (key, endpoint, len(calls), next(iter(calls.values()))[1])
                for (key, endpoint), calls in self.inflight.items()
            ],
            "pools": list(self.scheduler.pool_samples.values()),
        }

    async def monitor_calls(
        self, owner: str, key: VersionKey, endpoint: str, offset: int, limit: int
    ) -> list[tuple]:
        self._check_owner(owner)
        calls = self.inflight.get((key, endpoint), {})
        return [
            (call_id, root_id, started)
            for call_id, (root_id, started) in islice(
                calls.items(), offset, offset + limit
            )
        ]

    async def retire(self, owner: str, digest: str, timeout: float) -> bool:
        self._check_owner(owner)
        self.retiring.add(digest)
        # A root may reuse an already pinned environment later in the call.
        if any(
            t.environment_digest == digest
            for root in self.roots.values()
            for endpoints in root.pinned.values()
            for t in endpoints.values()
        ):
            return False
        return await self.scheduler.retire_profile(digest, timeout)

    async def in_use(self, owner: str, service_id: uuid.UUID) -> bool:
        self._check_owner(owner)
        return any(
            t.service_id == service_id
            for root in self.roots.values()
            for endpoints in root.pinned.values()
            for t in endpoints.values()
        )

    async def admit(self, owner, target, request_id):
        """Reserve only. An abandoned RPC can never start the business hook."""
        self._check_owner(owner)
        slot = await self.scheduler.reserve_task(target, request_id)
        ticket = secrets.token_urlsafe(32)
        timer = asyncio.get_running_loop().call_later(
            min(10, self.scheduler.settings.actor_lease_ttl_seconds * 0.8),
            lambda: asyncio.create_task(self.release(owner, ticket)),
        )
        self.reservations[ticket] = (target, request_id, slot, timer)
        return ticket

    async def release(self, owner, ticket):
        self._check_owner(owner)
        item = self.reservations.pop(ticket, None)
        if item:
            item[3].cancel()
            await item[2].release()

    async def execute_reserved(self, owner, ticket, payload, grpc, deadline):
        self._check_owner(owner)
        item = self.reservations.pop(ticket, None)
        if not item:
            raise PoolOverloadedError("reservation expired before dispatch")
        target, request_id, slot, timer = item
        timer.cancel()

        async def run():
            try:
                return await self.execute(owner, target, request_id, payload, grpc, deadline, slot=slot)
            finally:
                await slot.release()

        # The caller gets an explicit acknowledgement as soon as Ray owns the
        # input and the reservation has been consumed, independent of execution.
        job = asyncio.create_task(run())
        self.results[ticket] = job
        job.add_done_callback(lambda done: self._completed(ticket, done))

    def _completed(self, ticket, job):
        if not job.cancelled():
            job.exception()  # retrieve even when the gateway lost the acknowledgement
        if ticket in self.results:
            asyncio.get_running_loop().call_later(30, self.results.pop, ticket, None)

    async def wait_result(self, owner, ticket):
        self._check_owner(owner)
        job = self.results.pop(ticket)
        return await asyncio.shield(job)

    async def close(self, owner: str) -> None:
        self._check_owner(owner)
        tasks = {root.task for root in self.roots.values()} | set(self.results.values())
        self.results.clear()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for ticket in list(self.reservations):
            await self.release(owner, ticket)
        await self.scheduler.close()

    async def cancel(self, owner: str, request_id: uuid.UUID) -> list[dict] | None:
        self._check_owner(owner)
        root = self.roots.get(request_id)
        if root is None:
            return None
        if not root.task.cancelling():
            root.task.cancel()
        await asyncio.gather(root.task, return_exceptions=True)
        if not root.task.cancelled():
            return None
        return root.trace

    async def execute(
        self,
        owner: str,
        target: ResolvedEndpoint,
        request_id: uuid.UUID,
        payload: Any,
        grpc: bool,
        deadline: float,
        slot: TaskSlot | None = None,
    ) -> tuple[ExecutionOutcome, list]:
        self._check_owner(owner)
        if request_id in self.roots:
            raise RuntimeError("duplicate running invocation")
        remaining = deadline - time.time()
        if remaining <= 0:
            raise TimeoutError("invocation deadline exceeded")
        root = _Root(time.monotonic() + remaining, asyncio.current_task(), request_id)
        self.roots[request_id] = root
        try:
            # Gateway owns the execution timeout. Keep a fallback watchdog
            # for lost clients without racing explicit cancellation.
            async with asyncio.timeout(remaining + (10 if slot else 0)):
                result = await self._dispatch(
                    _Caller(root, request_id, (target.service_id,), 0, root.deadline),
                    target,
                    payload,
                    grpc,
                    slot=slot,
                )
            return result, root.trace
        finally:
            self.roots.pop(request_id, None)
            for key in root.pin_keys:
                self.pins[key] -= 1
                if not self.pins[key]:
                    del self.pins[key]

    async def _dispatch(
        self,
        caller: _Caller,
        target: ResolvedEndpoint,
        payload: Any,
        grpc: bool = False,
        slot: TaskSlot | None = None,
    ) -> ExecutionOutcome:
        admission = {"slot": slot} if slot else {}
        if target.task_type == "compute":
            if grpc:
                return await self.scheduler.execute_grpc(
                    target, caller.request_id, payload, **admission
                )
            return await self.scheduler.execute(
                target, caller.request_id, payload, internal_depth=caller.depth, **admission
            )

        # Only the router chooses caller identity and lineage. A user-provided
        # service name, header or request ID never grants access.
        token = secrets.token_urlsafe(32)
        self.callers[token] = caller
        dispatch = ServiceDispatch(
            ray.get_runtime_context().current_actor, token, caller.depth,
            self.invocation_timeout_seconds,
        )
        try:
            operation = self.scheduler.execute_grpc if grpc else self.scheduler.execute
            return await operation(
                target, caller.request_id, payload, dispatch=dispatch, **admission
            )
        finally:
            self.callers.pop(token, None)
            children = tuple(caller.children)
            for child in children:
                child.cancel()
            if children:
                await asyncio.gather(*children, return_exceptions=True)

    def _resolve(
        self, parent: _Caller, name: str, endpoint: str
    ) -> ResolvedEndpoint | ServiceReply:
        if self.registry.expires_at <= time.time():
            return ServiceReply(
                code="UNAVAILABLE", message="service routing snapshot expired"
            )
        current = self.registry.routes.get(name, {})
        live = current.get(endpoint)
        if (
            not live
            or "service" not in live.io_type
            or (parent.path[-1], live.service_id, endpoint) not in self.registry.grants
        ):
            return ServiceReply(
                code="PERMISSION_DENIED", message="target unavailable or not authorized"
            )
        if live.service_id in parent.path:
            return ServiceReply(code="CALL_CYCLE", message="circular service call")
        pinned = parent.root.pinned.get(name, current)
        target = pinned.get(endpoint)
        if (
            not target
            or target.service_id != live.service_id
            or "service" not in target.io_type
        ):
            return ServiceReply(
                code="VERSION_MISMATCH",
                message="endpoint unavailable in pinned release",
            )
        if (
            name not in parent.root.pinned
            and target.environment_digest in self.retiring
        ):
            return ServiceReply(code="UNAVAILABLE", message="environment retiring")
        return target

    async def call(
        self,
        token: str,
        name: str,
        endpoint: str,
        args: tuple,
        kwargs: dict,
        local_depth: int,
    ) -> ServiceReply:
        parent = self.callers.get(token)
        if parent is None:
            return ServiceReply(
                code="PERMISSION_DENIED", message="caller is no longer active"
            )
        root = parent.root
        depth = max(parent.depth, local_depth) + 1
        if depth > MAX_DEPTH or len(parent.path) > MAX_SERVICE_DEPTH:
            return ServiceReply(
                code="DEPTH_EXCEEDED", message="internal call depth limit exceeded"
            )
        if len(root.trace) >= MAX_CALLS:
            return ServiceReply(
                code="CALL_LIMIT", message="service call budget exhausted"
            )
        if time.monotonic() >= parent.deadline:
            return ServiceReply(code="TIMEOUT", message="parent deadline expired")

        started = time.monotonic()
        call_id = uuid.uuid4()
        entry = {
            "id": str(call_id),
            "parent_id": str(parent.request_id),
            "service": name,
            "endpoint": endpoint,
            "depth": len(parent.path),
            "status": "FAILED",
            "duration_ms": 0,
        }
        root.trace.append(entry)
        task = asyncio.current_task()
        parent.children.add(task)
        try:
            result = await self._invoke(
                parent, name, endpoint, call_id, depth, args, kwargs, entry
            )
            if result.code:
                entry["code"] = result.code
            else:
                entry["status"] = "SUCCEEDED"
            return result
        except asyncio.CancelledError:
            entry["status"] = "CANCELLED"
            raise
        except TimeoutError:
            entry["status"] = "TIMED_OUT"
            entry["code"] = "TIMEOUT"
            return ServiceReply(code="TIMEOUT", message="service call timed out")
        except PoolOverloadedError:
            entry["code"] = "OVERLOADED"
            return ServiceReply(code="OVERLOADED", message="target capacity exhausted")
        except Exception as exc:  # noqa: BLE001 - redact all downstream exceptions
            # Never expose target exceptions, arguments, storage URLs or logs to the caller.
            logger.warning(
                "Service call %s unavailable (%s)", call_id, type(exc).__name__
            )
            entry["code"] = "UNAVAILABLE"
            return ServiceReply(
                code="UNAVAILABLE", message="service execution unavailable"
            )
        finally:
            entry["duration_ms"] = round((time.monotonic() - started) * 1000, 2)
            parent.children.discard(task)

    async def _invoke(
        self,
        parent: _Caller,
        name: str,
        endpoint: str,
        call_id: uuid.UUID,
        depth: int,
        args: tuple,
        kwargs: dict,
        entry: dict,
    ) -> ServiceReply:
        target = self._resolve(parent, name, endpoint)
        if isinstance(target, ServiceReply):
            return target
        spec = EndpointDefinition.from_manifest(
            next(item for item in target.endpoint_manifest if item["id"] == endpoint)
        )
        try:
            payload = _arguments(spec, target, args, kwargs)
        except (TypeError, ContractValidationError):
            return ServiceReply(
                code="INVALID_ARGUMENT",
                message="parameters do not match target contract",
            )

        # There is no await between resolution and pinning, even for concurrent siblings.
        root = parent.root
        key = VersionKey.of(target)
        if name not in root.pinned:
            root.pinned[name] = self.registry.routes[name]
            root.pin_keys.append(key)
            self.pins[key] += 1
        entry.update(
            service_id=str(target.service_id),
            revision=target.revision,
            task_type=target.task_type,
            environment_digest=target.environment_digest,
            artifact_digest=target.artifact_digest,
            revision_id=str(target.revision_id),
            runtime_profile=target.runtime_profile,
            runtime_profile_version_id=str(target.runtime_profile_version_id)
            if target.runtime_profile_version_id
            else None,
            config_version_id=str(target.config_version_id)
            if target.config_version_id
            else None,
        )
        # A downstream override can shorten, but never extend, its caller's budget.
        timeout = target.timeout_seconds(self.invocation_timeout_seconds)
        deadline = min(parent.deadline, time.monotonic() + timeout)
        child = _Caller(root, call_id, (*parent.path, target.service_id), depth, deadline)
        group = (key, endpoint)
        calls = self.inflight.setdefault(group, {})
        calls[call_id] = (root.request_id, time.time())
        try:
            async with asyncio.timeout(max(0, deadline - time.monotonic())):
                outcome = await self._dispatch(child, target, payload)
        finally:
            del calls[call_id]
            if not calls:
                del self.inflight[group]
        # Never copy another service's stdout into the caller or its audit trace.
        if not outcome.succeeded:
            return ServiceReply(code="CHILD_FAILED", message="target Hook failed")
        try:
            validate_native(outcome.value, spec.response_schema, ("result",))
        except ContractValidationError:
            return ServiceReply(
                code="INVALID_RESULT", message="target returned an invalid result"
            )
        return ServiceReply(value=outcome.value)


# Owned by the gateway's Ray job. No automatic replay of side-effecting calls.
RouterActor = ray.remote(
    num_cpus=0, max_concurrency=10000, max_restarts=0, max_task_retries=0
)(ServiceRouter)
