import asyncio
import time
import uuid
from dataclasses import replace
from types import SimpleNamespace

import pytest
from pydantic import SecretStr

from pyscripts.config import Settings
from pyscripts.runtime import router
from pyscripts.runtime.directory import PoolOverloadedError
from pyscripts.runtime.output import ExecutionOutcome
from pyscripts.runtime.target import ResolvedEndpoint


def target(name: str, task_type: str) -> ResolvedEndpoint:
    return ResolvedEndpoint(
        service_id=uuid.uuid4(),
        service_name=name,
        revision="v1",
        revision_id=uuid.uuid4(),
        artifact_uri="file:///tmp/example",
        artifact_digest="a" * 64,
        runtime_profile="pool@1",
        environment_digest="pool1",
        endpoint_manifest=[
            {
                "id": "run",
                "entrypoint": "app:run",
                "task_type": task_type,
                "io_type": ["service"],
                "x": {"type": "Int64"},
                "response_schema": {"type": "Int64"},
            }
        ],
        endpoint_id="run",
        task_type=task_type,
        entrypoint="app:run",
        io_type=("service",),
        parameter_order=("x",),
    )


async def test_router_limits_identity_and_pinning(monkeypatch):
    settings = Settings(database_url=SecretStr("sqlite+aiosqlite:///:memory:"))
    caller = target("caller", "io")
    first = target("backend", "compute")
    second = replace(
        first,
        revision="v2",
        revision_id=uuid.uuid4(),
        runtime_profile="pool@2",
        environment_digest="pool2",
    )

    def registry(endpoint, ttl=30):
        return router.Registry(
            {"backend": {"run": endpoint}},
            {(caller.service_id, endpoint.service_id, "run")},
            time.time() + ttl,
        )

    scheduler = router.ServiceRouter(settings, "owner", registry(first, ttl=-1))
    monkeypatch.setattr(
        router.ray,
        "get_runtime_context",
        lambda: SimpleNamespace(current_actor=object()),
    )
    captured = []
    seen = []

    async def fake_execute(
        endpoint, request_id, params, *, dispatch=None, internal_depth=0
    ):
        if endpoint is not caller:
            seen.append((endpoint.revision, endpoint.runtime_profile))
            return ExecutionOutcome(succeeded=True, value=params["x"])
        captured.append(dispatch.token)

        async def call(depth=0):
            return await scheduler.call(
                dispatch.token, "backend", "run", (1,), {}, depth
            )

        assert (await call()).code == "UNAVAILABLE"
        await scheduler.publish("owner", registry(first))
        assert (await call(router.MAX_DEPTH)).code == "DEPTH_EXCEEDED"
        assert (await call()).value == 1
        await scheduler.publish("owner", registry(second))
        assert await scheduler.in_use("owner", first.service_id)
        assert not await scheduler.retire("owner", "pool1", 1)
        values = await asyncio.gather(call(), call())
        assert [v.value for v in values] == [1, 1]
        # A service recreated under the same name cannot inherit a pinned identity.
        await scheduler.publish(
            "owner", registry(replace(second, service_id=uuid.uuid4()))
        )
        assert (await call()).code == "VERSION_MISMATCH"
        monkeypatch.setattr(router, "MAX_CALLS", 1)
        assert (await call()).code == "CALL_LIMIT"
        return ExecutionOutcome(succeeded=True, value=10)

    monkeypatch.setattr(scheduler.scheduler, "execute", fake_execute)
    try:
        with pytest.raises(PermissionError):
            await scheduler.publish("bad", registry(first))
        outcome, trace = await scheduler.execute(
            "owner", caller, uuid.uuid4(), {}, False, time.time() + 10
        )
        assert outcome.value == 10
        assert seen == [("v1", "pool@1")] * 3
        assert len({entry["id"] for entry in trace}) == len(trace)
        assert not await scheduler.in_use("owner", first.service_id)
        assert not scheduler.roots and not scheduler.callers
        stale = await scheduler.call(captured[0], "backend", "run", (1,), {}, 0)
        assert stale.code == "PERMISSION_DENIED"
    finally:
        await scheduler.close("owner")


async def test_full_pool_rejects_child_instead_of_waiting_for_parent(monkeypatch):
    settings = Settings(
        database_url=SecretStr("sqlite+aiosqlite:///:memory:"),
        actor_max_per_profile=1,
        actor_max_io=1,
        actor_target_io_concurrency=1,
    )
    scheduler = router.ServiceRouter(settings, "owner", router.Registry({}, set(), 0))
    pool = scheduler.scheduler

    async def reject(*args):
        return None

    async def full_pool(profile):
        from pyscripts.runtime.directory import ActorCandidate

        handle = SimpleNamespace(try_reserve=SimpleNamespace(remote=reject))
        return [ActorCandidate(0, handle, {"state": "SATURATED_IO", "active_io": 1})]

    async def no_more_replicas(profile, desired):
        return []

    monkeypatch.setattr(pool, "_pool_snapshot", full_pool)
    monkeypatch.setattr(pool, "_schedule_actor_count", no_more_replicas)
    try:
        with pytest.raises(PoolOverloadedError):
            await asyncio.wait_for(
                pool.reserve(target("backend", "io"), uuid.uuid4(), nested=True), 1
            )
    finally:
        await scheduler.close("owner")


async def test_live_snapshot_counts_concurrent_children_and_cleans_up_on_cancel(
    monkeypatch,
):
    settings = Settings()
    source = target("frontend", "io")
    dest = replace(target("backend", "compute"), config_version_id=uuid.uuid4())
    routes = router.Registry(
        {"backend": {"run": dest}},
        {(source.service_id, dest.service_id, "run")},
        time.time() + 30,
    )
    scheduler = router.ServiceRouter(settings, "owner", routes)
    monkeypatch.setattr(
        router.ray,
        "get_runtime_context",
        lambda: SimpleNamespace(current_actor=object()),
    )
    started = asyncio.Event()
    wait = asyncio.Event()
    key = router.VersionKey.of(dest)
    root_id = uuid.uuid4()

    async def execute(endpoint, request_id, params, *, dispatch=None, internal_depth=0):
        if endpoint is source:
            await asyncio.gather(
                *(
                    scheduler.call(dispatch.token, "backend", "run", (i,), {}, 0)
                    for i in range(2)
                )
            )
        else:
            if len(scheduler.inflight[key, "run"]) == 2:
                started.set()
            await wait.wait()
        return ExecutionOutcome(succeeded=True, value=0)

    monkeypatch.setattr(scheduler.scheduler, "execute", execute)
    task = asyncio.create_task(
        scheduler.execute("owner", source, root_id, {}, False, time.time() + 15)
    )
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
        with pytest.raises(PermissionError):
            await scheduler.monitor("wrong-owner")
        with pytest.raises(PermissionError):
            await scheduler.monitor_calls("wrong-owner", key, "run", 0, 2)
        snapshot = await scheduler.monitor("owner")
        assert snapshot["pins"] == {key: 1}
        assert snapshot["calls"][0][:3] == (key, "run", 2)
        first = await scheduler.monitor_calls("owner", key, "run", 0, 1)
        second = await scheduler.monitor_calls("owner", key, "run", 1, 1)
        assert first[0][1] == second[0][1] == root_id
        assert first[0][0] != second[0][0]
        await scheduler.cancel("owner", root_id)
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not scheduler.inflight and not scheduler.pins
    finally:
        wait.set()
        await scheduler.close("owner")


async def test_task_reservations_are_single_use_and_expire_without_dispatch(
    monkeypatch,
):
    from unittest.mock import AsyncMock

    from pyscripts.runtime.directory import TaskSlot

    config = Settings(actor_lease_ttl_seconds=0.25)
    service = router.ServiceRouter(
        config, "owner", router.Registry({}, set(), time.time() + 60)
    )
    job = replace(target("jobs", "compute"), async_task=True)
    limit = asyncio.BoundedSemaphore(1)

    async def reserve(*args):
        await limit.acquire()
        return TaskSlot(compute=limit)

    execute = AsyncMock(return_value=ExecutionOutcome(True, 3))
    monkeypatch.setattr(service.scheduler, "reserve_task", reserve)
    monkeypatch.setattr(service.scheduler, "execute", execute)
    try:
        stale = await service.admit("owner", job, uuid.uuid4())
        assert limit.locked()
        await asyncio.wait_for(limit.acquire(), 1)
        limit.release()
        assert not service.reservations
        with pytest.raises(PoolOverloadedError):
            await service.execute_reserved("owner", stale, {}, False, time.time() + 1)
        execute.assert_not_awaited()
        released = await service.admit("owner", job, uuid.uuid4())
        await service.release("owner", released)
        assert not limit.locked()
        ticket = await service.admit("owner", job, uuid.uuid4())
        await service.execute_reserved("owner", ticket, {}, False, time.time() + 1)
        result, _ = await service.wait_result("owner", ticket)
        assert result.value == 3 and not limit.locked()
        with pytest.raises(PoolOverloadedError):
            await service.execute_reserved("owner", ticket, {}, False, time.time() + 1)
        execute.assert_awaited_once()
    finally:
        await service.close("owner")


async def test_late_completion_is_not_a_cancellation_acknowledgement(monkeypatch):
    service = router.ServiceRouter(
        Settings(), "owner", router.Registry({}, set(), time.time() + 60)
    )
    entered = asyncio.Event()
    request_id = uuid.uuid4()

    async def ignores_cancellation(*args, **kwargs):
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            return ExecutionOutcome(True, 3)

    monkeypatch.setattr(service.scheduler, "execute", ignores_cancellation)
    try:
        job = asyncio.create_task(
            service.execute(
                "owner",
                target("jobs", "compute"),
                request_id,
                {},
                False,
                time.time() + 5,
            )
        )
        await asyncio.wait_for(entered.wait(), 1)
        assert await service.cancel("owner", request_id) is None
        assert (await job)[0].succeeded
    finally:
        await service.close("owner")
