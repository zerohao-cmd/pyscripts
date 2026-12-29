"""One-shot dispatch. Only the identifier, execution metadata and result references survive."""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import undefer

from pyscripts.db import session_scope
from pyscripts.models import (
    EndpointInvocationPolicy,
    Invocation,
    InvocationExecution,
    InvocationLog,
    TaskPayload,
    TaskRequest,
)
from pyscripts.models import InvocationStatus as State
from pyscripts.repository import PlatformRepository
from pyscripts.runtime.directory import PoolOverloadedError
from pyscripts.runtime.loader import EndpointDefinition, TaskResult, task_result
from pyscripts.runtime.output import ExecutionOutcome, error_summary, trace_metadata
from pyscripts.tasks.payloads import PayloadUnavailable, discard
from pyscripts.tasks.service import TaskError, TaskService

logger = logging.getLogger(__name__)
CHECK_INTERVAL = 15
WRITE_GRACE = 90
STORAGE_ERRORS = (PayloadUnavailable, SQLAlchemyError, OSError, TimeoutError)


async def db_time(session):
    if session.get_bind().dialect.name == "postgresql":
        return await session.scalar(select(func.clock_timestamp()))
    return datetime.now(UTC)


@asynccontextmanager
async def admission(scheduler, target, key, data):
    if hasattr(scheduler, "task_admission"):
        async with scheduler.task_admission(target, key, data) as execute:
            yield execute
    else:
        # In-process executors have no remote handoff.
        invoke = (
            scheduler.execute_grpc if isinstance(data, bytes) else scheduler.execute
        )

        async def local(accepted):
            accepted()
            return await invoke(target, key, data)

        yield local


class TaskDispatcher:
    def __init__(self, service: TaskService, scheduler):
        self.api, self.scheduler = service, scheduler
        self.factory = service.factory
        self.settings = service.settings
        service.dispatcher = self
        self.running = {}
        self.stopping = False
        self.last_ok = {}
        self.failures = {name: 0 for name in ("recover", "cleanup", "objects")}
        self.last_dispatch_at = None
        self.storage_retry_at = 0.0

    def start(self):
        self.started_at = datetime.now(UTC)
        interval = self.settings.task_cleanup_interval_seconds
        self.maintenance = asyncio.create_task(
            self._periodic("recover", self.recover, CHECK_INTERVAL)
        )
        self.cleaner = asyncio.create_task(
            self._periodic("cleanup", self.cleanup, interval)
        )
        self.collector = asyncio.create_task(
            self._periodic("objects", self.api.payloads.collect, interval)
        )

    def _success(self, name):
        self.last_ok[name] = datetime.now(UTC)
        self.failures[name] = 0

    def _failure(self, name, exc):
        self.failures[name] += 1
        logger.error("Task %s deferred (%s)", name, type(exc).__name__)

    def _current(self, name, seconds):
        elapsed = datetime.now(UTC) - self.last_ok.get(name, self.started_at)
        return self.failures[name] < 3 and elapsed.total_seconds() <= seconds

    def healthy(self):
        return (
            not self.stopping
            and not self.maintenance.done()
            and self._current("recover", 60)
        )

    def metrics(self):
        interval = self.settings.task_cleanup_interval_seconds
        return {
            "healthy": self.healthy(),
            "storage_enabled": self.api.payloads.enabled
            and self.storage_retry_at <= time.monotonic(),
            "submission_enabled": self.api.settings.task_submission_enabled,
            "last_dispatch_at": self.last_dispatch_at,
            "last_success": dict(self.last_ok),
            "failures": dict(self.failures),
            "cleanup_healthy": all(
                not task.done()
                and self._current(name, interval + 120)
                and not self.failures[name]
                for name, task in (
                    ("cleanup", self.cleaner),
                    ("objects", self.collector),
                )
            ),
        }

    def stop_accepting(self):
        self.stopping = True

    async def close(self):
        self.stop_accepting()
        loops = (self.maintenance, self.cleaner, self.collector)
        for task in loops:
            task.cancel()
        await asyncio.gather(*loops, return_exceptions=True)
        pending = [job for job, _ in self.running.values()]
        if pending:
            _, pending = await asyncio.wait(
                pending, timeout=self.settings.task_shutdown_seconds
            )
            for job in pending:
                job.cancel()
            await asyncio.gather(*pending, return_exceptions=True)

    async def dispatch(self, owner, key, digest, service, endpoint, payload, method):
        # Do not tie the transaction, Ray submission or finish to the HTTP/RPC
        # lifetime. The DB primary key is authoritative across gateway processes.
        if key in self.running:
            _, reply = self.running[key]
            await asyncio.shield(reply)
            async with self.factory() as session:
                existing = await self.api._lookup(session, owner, key, digest)
                if existing:
                    return existing, False
            raise TaskError(503, "SUBMISSION_INTERRUPTED")
        if self.stopping:
            raise TaskError(503, "SUBMISSION_DISABLED")
        if self.storage_retry_at > time.monotonic():
            raise TaskError(503, "STORAGE_UNAVAILABLE")
        if len(self.running) >= self.settings.task_concurrency:
            raise TaskError(429, "OVERLOADED")
        scheduler = self.scheduler()
        if hasattr(scheduler, "ready") and not scheduler.ready():
            raise TaskError(503, "RAY_UNAVAILABLE")
        reply = asyncio.get_running_loop().create_future()
        job = asyncio.create_task(
            self._run(
                scheduler, reply, owner, key, digest, service, endpoint, payload, method
            )
        )
        self.running[key] = job, reply
        job.add_done_callback(lambda _: self._completed(key, reply))
        result = await asyncio.shield(reply)
        if isinstance(result, TaskError):
            raise result
        return result

    def _completed(self, key, reply):
        self.running.pop(key, None)
        if not reply.done():
            reply.set_result(TaskError(503, "SUBMISSION_INTERRUPTED"))

    async def _run(
        self, scheduler, reply, owner, key, digest, service, endpoint, payload, method
    ):
        dispatch_id = uuid.uuid4()
        try:
            status, target, data = await self.api.register(
                owner, key, digest, service, endpoint, payload, method, dispatch_id
            )
            del payload
            if target is None:
                reply.set_result((status, False))
                return
            await self._execute(scheduler, reply, status, dispatch_id, target, data)
        except TaskError as exc:
            if not reply.done():
                reply.set_result(exc)
        except Exception as exc:  # noqa: BLE001 - the deadline closes a failed write
            logger.error("Task %s interrupted (%s)", key, type(exc).__name__)
            if not reply.done():
                reply.set_result(TaskError(503, "SUBMISSION_INTERRUPTED"))

    async def _start(self, key, dispatch_id, seconds):
        async with session_scope(self.factory) as session:
            now = await db_time(session)
            fenced = await session.execute(
                update(TaskRequest)
                .where(
                    TaskRequest.task_id == key,
                    TaskRequest.dispatch_id == dispatch_id,
                    TaskRequest.check_after > now,
                )
                .values(check_after=now + timedelta(seconds=seconds + WRITE_GRACE))
            )
            if not fenced.rowcount:
                return None
            await session.execute(
                update(Invocation)
                .where(Invocation.id == key)
                .values(status=State.RUNNING, started_at=now)
            )
            return now

    async def _execute(self, scheduler, reply, status, dispatch_id, target, data):
        key = status.task_id
        seconds = target.timeout_seconds(self.settings.invocation_timeout_seconds)
        started = None

        def accepted():
            self.last_dispatch_at = datetime.now(UTC)
            reply.set_result(
                (
                    status.model_copy(
                        update={"status": State.RUNNING, "started_at": started}
                    ),
                    True,
                )
            )

        try:
            async with admission(scheduler, target, key, data) as execute:
                started = await self._start(key, dispatch_id, seconds)
                if not started:
                    raise TaskError(503, "SUBMISSION_INTERRUPTED")
                async with asyncio.timeout(seconds) as execution_timeout:
                    raw = await execute(accepted)
        except PoolOverloadedError:
            await self.finish(key, dispatch_id, State.FAILED, "ADMISSION_REJECTED")
            raise TaskError(429, "ADMISSION_REJECTED") from None
        except TimeoutError:
            if not started:
                await self.finish(key, dispatch_id, State.FAILED, "ADMISSION_TIMEOUT")
                raise TaskError(503, "ADMISSION_TIMEOUT") from None
            if reply.done() and execution_timeout.expired():
                await self.finish(
                    key, dispatch_id, State.TIMED_OUT, "EXECUTION_TIMEOUT"
                )
                return
            await self.finish(key, dispatch_id, State.FAILED, "OUTCOME_UNKNOWN")
            raise TaskError(503, "OUTCOME_UNKNOWN") from None
        except (asyncio.CancelledError, Exception) as exc:
            # Admission alone cannot execute the Hook. After the command was
            # issued any lost acknowledgement is ambiguous, including shutdown.
            code = "OUTCOME_UNKNOWN" if started else "ADMISSION_FAILED"
            await self.finish(key, dispatch_id, State.FAILED, code)
            if isinstance(exc, asyncio.CancelledError):
                raise
            raise TaskError(503, code) from None

        outcome = (
            raw if isinstance(raw, ExecutionOutcome) else ExecutionOutcome(True, raw)
        )
        if outcome.error_type == "INVALID_PAYLOAD":
            return await self.finish(key, dispatch_id, State.FAILED, "INVALID_PAYLOAD")
        if not isinstance(outcome.value, TaskResult):
            if isinstance(data, bytes):
                return await self.finish(
                    key, dispatch_id, State.FAILED, "RESULT_ENCODING_FAILED"
                )
            spec = next(
                e for e in target.endpoint_manifest if e["id"] == target.endpoint_id
            )
            outcome = task_result(
                outcome,
                EndpointDefinition.from_manifest(spec),
                {
                    "service": target.service_name,
                    "revision": target.revision,
                    "request_id": str(key),
                    "endpoint": target.endpoint_id,
                },
                None,
            )
        state = State.SUCCEEDED if outcome.succeeded else State.FAILED
        code = None
        if not outcome.succeeded:
            code = (
                "RESULT_ENCODING_FAILED"
                if outcome.error_type == "RESULT_ENCODING_FAILED"
                else "SCRIPT_FAILED"
            )
        await self.finish(key, dispatch_id, state, code, outcome)

    async def finish(self, key, dispatch_id, state, code, outcome=None):
        # Retry only the write. A lost commit acknowledgement or late worker
        # cannot overwrite a terminal row, even after this ID has been reused.
        for delay in (0, 1, 2):
            if delay:
                await asyncio.sleep(delay)
            try:
                async with asyncio.timeout(20):
                    return await self._persist(key, dispatch_id, state, code, outcome)
            except STORAGE_ERRORS:
                logger.warning("Task %s result write deferred", key)
        if outcome:
            self.storage_retry_at = time.monotonic() + 15
            return await self._persist(
                key, dispatch_id, State.FAILED, "RESULT_STORAGE_FAILED", None
            )
        logger.error("Could not write terminal state for %s", key)
        return False

    async def _persist(self, key, dispatch_id, state, code, outcome):
        payloads, errors = [], {}
        if outcome:
            errors.update(outcome.value.errors)
            for kind, data in outcome.value.payloads.items():
                if len(data) > self.api.payloads.limit or (
                    kind == "GRPC"
                    and len(data) > self.settings.grpc_max_send_message_bytes
                ):
                    errors[kind] = "RESULT_TOO_LARGE"
                else:
                    payloads.append(await self.api.payloads.prepare(key, kind, data))
            if not payloads:
                code = (
                    "RESULT_TOO_LARGE"
                    if errors and set(errors.values()) == {"RESULT_TOO_LARGE"}
                    else "RESULT_ENCODING_FAILED"
                )
                state = State.FAILED
        async with session_scope(self.factory) as session:
            task = await session.scalar(
                select(TaskRequest)
                .where(
                    TaskRequest.task_id == key,
                    TaskRequest.dispatch_id == dispatch_id,
                    TaskRequest.check_after.is_not(None),
                )
                .with_for_update()
            )
            if not task:
                return False
            now = await db_time(session)
            for payload in payloads:
                await self.api.payloads.attach(session, payload)
            task.formats = [p.kind for p in payloads]
            task.format_errors = errors
            if payloads:
                task.cleanup_at = task.result_expires_at = now + timedelta(
                    hours=self.settings.task_result_ttl_hours
                )
            await self._terminal(session, task, now, state, code, outcome)
            return True

    async def _terminal(self, session, task, now, state, code, outcome=None):
        task.error_code = code
        task.needs_reconciliation = code == "OUTCOME_UNKNOWN"
        if task.needs_reconciliation:
            logger.error("Manual reconciliation required for task %s", task.task_id)
        task.dispatch_id = task.check_after = None
        task.dedup_expires_at = now + timedelta(
            hours=self.settings.task_dedup_ttl_hours
        )
        error = code
        if outcome and not outcome.succeeded:
            error = (
                error_summary(
                    ": ".join(filter(None, [outcome.error_type, outcome.error_message]))
                )
                or code
            )
        await PlatformRepository(session).finish_invocation(
            task.task_id,
            state,
            error,
            service_calls=outcome.service_calls if outcome else None,
        )

    async def recover(self):
        # No ownership transfer or re-dispatch. Only close abandoned metadata.
        async with session_scope(self.factory) as session:
            now = await db_time(session)
            expired = list(
                await session.scalars(
                    select(TaskRequest)
                    .where(TaskRequest.check_after <= now)
                    .limit(100)
                    .with_for_update(skip_locked=True)
                )
            )
            for task in expired:
                if task.dispatch_id is None:  # migrated legacy input
                    task.cleanup_at = now + timedelta(
                        hours=self.settings.task_result_ttl_hours
                    )
                await self._terminal(
                    session, task, now, State.FAILED, "OUTCOME_UNKNOWN"
                )
            return len(expired) == 100

    async def _periodic(self, name, operation, interval):
        while not self.stopping:
            try:
                more = await operation()
                self._success(name)
                delay = 1 if more else interval
            except Exception as exc:  # noqa: BLE001 - isolate background maintenance failures
                self._failure(name, exc)
                delay = min(interval, CHECK_INTERVAL)
            await asyncio.sleep(delay)

    async def cleanup(self):
        async with session_scope(self.factory) as session:
            now = await db_time(session)
            expired = list(
                await session.scalars(
                    select(TaskRequest)
                    .where(
                        TaskRequest.cleanup_at <= now,
                    )
                    .limit(500)
                    .with_for_update(skip_locked=True)
                )
            )
            if expired:
                ids = [t.task_id for t in expired]
                await discard(session, TaskPayload.task_id.in_(ids))
                # Only pre-upgrade tasks may have independent log rows.
                await session.execute(
                    delete(InvocationLog).where(InvocationLog.invocation_id.in_(ids))
                )
                rows = await session.scalars(
                    select(InvocationExecution)
                    .where(InvocationExecution.invocation_id.in_(ids))
                    .options(undefer(InvocationExecution.service_calls))
                )
                for row in rows:
                    row.service_calls = trace_metadata(row.service_calls)
                    row.log_bytes, row.logs_truncated = 0, False
                for task in expired:
                    task.formats = []
                    task.cleanup_at = None
            stale = list(
                await session.scalars(
                    select(TaskRequest.task_id)
                    .where(
                        TaskRequest.dedup_expires_at <= now,
                        TaskRequest.needs_reconciliation.is_(False),
                    )
                    .limit(500)
                    .with_for_update(skip_locked=True)
                )
            )
            if stale:
                await discard(session, TaskPayload.task_id.in_(stale))
                await session.execute(
                    delete(TaskRequest).where(TaskRequest.task_id.in_(stale))
                )
                await delete_calls(session, stale)

        async with session_scope(self.factory) as session:
            policy = EndpointInvocationPolicy
            ranked = (
                select(
                    Invocation.id,
                    func.coalesce(policy.retention_count, 100).label("retain"),
                    func.row_number()
                    .over(
                        partition_by=(Invocation.service_id, Invocation.endpoint_id),
                        order_by=(Invocation.started_at.desc(), Invocation.id.desc()),
                    )
                    .label("position"),
                )
                .outerjoin(
                    policy,
                    (policy.service_id == Invocation.service_id)
                    & (policy.endpoint_id == Invocation.endpoint_id),
                )
                .where(
                    Invocation.finished_at.is_not(None),
                    Invocation.async_task.is_(False),
                )
                .subquery()
            )
            ids = list(
                await session.scalars(
                    select(ranked.c.id)
                    .where(ranked.c.position > ranked.c.retain)
                    .limit(5000)
                )
            )
            if ids:
                await delete_calls(session, ids)
        return len(stale) == 500 or len(expired) == 500 or len(ids) == 5000


async def delete_calls(session, ids):
    await session.execute(
        delete(InvocationLog).where(InvocationLog.invocation_id.in_(ids))
    )
    await session.execute(
        delete(InvocationExecution).where(InvocationExecution.invocation_id.in_(ids))
    )
    await session.execute(delete(Invocation).where(Invocation.id.in_(ids)))
