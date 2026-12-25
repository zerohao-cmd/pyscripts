import asyncio
import time
import uuid
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient
from oidc_provider import login_admin
from pydantic import SecretStr
from sqlalchemy import text

from pyscripts.api import create_app
from pyscripts.config import Settings
from pyscripts.db import create_schema, session_scope
from pyscripts.models import InvocationStatus, ServiceConfigVersion
from pyscripts.repository import PlatformRepository
from pyscripts.runtime.directory import ProfilePoolScheduler
from pyscripts.runtime.router import VersionKey
from pyscripts.schemas import CreateServiceRequest, ResolvedRevisionRequest
from pyscripts.service_config import record_release


@pytest.fixture
def console(tmp_path):
    app = create_app(
        Settings(
            database_url=SecretStr(f"sqlite+aiosqlite:///{tmp_path / 'monitor.db'}"),
            grpc_enabled=False,
            invocation_timeout_seconds=125,
            require_registered_runtime_profiles=False,
        )
    )
    with TestClient(app) as client:
        yield client, app.state.monitor


async def seed(monitor):
    async with session_scope(monitor.sessions) as session:
        repo = PlatformRepository(session)
        service = await repo.create_service(
            CreateServiceRequest(
                name="orders",
                git_url="https://example.invalid/orders.git",
            )
        )
        revision = await repo.create_revision(
            service.id,
            ResolvedRevisionRequest(
                revision="r1",
                artifact_uri="file:///artifact.zip",
                artifact_digest="a" * 64,
                runtime_profile="etl@v1",
                requires_python=">=3.12",
                dependencies=[],
                endpoints=[
                    {
                        "id": "run",
                        "task_type": "compute",
                        "entrypoint": "app:run",
                        "time_out": 0.25,
                    }
                ],
            ),
        )
        await repo.activate_revision(service.id, revision.id)
        first = await repo.resolve_endpoint("orders", "run")
        call = await repo.begin_invocation(first, transport="REST")
        finished = await repo.begin_invocation(first, transport="REST")
        await repo.finish_invocation(finished.id, InvocationStatus.SUCCEEDED)
        config = ServiceConfigVersion(
            service_id=service.id,
            revision_id=revision.id,
            version=1,
            config_schema_digest="abc",
            values={"secret": "NEVER_DISPLAY"},
            source="MANUAL",
            created_by="operator",
        )
        session.add(config)
        await session.flush()
        service.active_config_version_id = config.id
        await record_release(session, service, revision, "MANUAL")
        current = replace(first, config_version_id=config.id)
        for _ in range(3):
            await repo.begin_invocation(current, transport="GRPC")
        return first, current, call.id


def test_grouping_filter_cache_and_drain(console, monkeypatch):
    client, monitor = console
    first, current, old_call = client.portal.call(seed, monitor)
    path = f"/admin/services/{first.service_id}/runtime"
    for url in (path, path + "/invocations", "/admin/runtime/overview"):
        assert client.get(url).status_code == 401
    login_admin(client)
    ray = AsyncMock(
        return_value={"calls": [], "pins": {VersionKey.of(first): 1}, "pools": []}
    )
    monkeypatch.setattr(monitor.scheduler, "monitor", ray)

    async def burst():
        results = await asyncio.gather(*(monitor.snapshot() for _ in range(10)))
        assert all(result is results[0] for result in results)

    client.portal.call(burst)
    result = client.get(path)
    assert result.status_code == 200, result.text
    assert "NEVER_DISPLAY" not in result.text
    active, previous = result.json()["versions"]
    assert active["config_version"] == 1 and active["state"] == "CURRENT"
    assert active["incoming"] == 3 and active["endpoints"][0]["timeout_seconds"] == 0.25
    assert previous["state"] == "DRAINING" and previous["incoming"] == 1
    assert previous["config_version"] is None and previous["pinned_roots"] == 1
    assert client.get("/admin/runtime/overview").json()["services"][0]["incoming"] == 4
    assert ray.await_count == 1
    rows = client.get(
        path + "/invocations", params={"revision_id": str(first.revision_id)}
    ).json()
    assert [row["id"] for row in rows] == [str(old_call)]
    assert (
        len(
            client.get(
                path + "/invocations",
                params={
                    "config_version_id": str(current.config_version_id),
                    "offset": 1,
                    "limit": 1,
                },
            ).json()
        )
        == 1
    )

    async def finish():
        async with session_scope(monitor.sessions) as session:
            await PlatformRepository(session).finish_invocation(
                old_call, InvocationStatus.CANCELLED
            )

    client.portal.call(finish)
    monitor._expires = 0
    assert client.get(path).json()["versions"][1]["state"] == "DRAINING"
    ray.return_value["pins"] = {}
    monitor._expires = 0
    assert client.get(path).json()["versions"][1]["state"] == "DRAINED"
    ray.side_effect = TimeoutError
    monitor._expires = 0
    partial = client.get(path).json()
    assert not partial["router_available"]
    assert partial["summary"]["incoming"] == 3
    assert partial["summary"]["cross_service"] is None
    assert partial["versions"][1]["state"] == "UNKNOWN"


def test_idle_monitor_no_ray_and_index_upgrade(console, monkeypatch):
    client, monitor = console
    login_admin(client)
    connect = AsyncMock(side_effect=AssertionError("unexpected Ray connection"))
    monkeypatch.setattr(monitor.scheduler, "_connect", connect)
    response = client.get("/admin/runtime/overview").json()
    assert (
        response["services"] == []
        and response["pools"] == []
        and response["router_available"]
    )
    connect.assert_not_awaited()

    async def upgrade():
        engine = client.app.state.engine
        async with engine.begin() as conn:
            await conn.execute(text("DROP INDEX ix_invocations_inflight"))
        await create_schema(engine)
        await create_schema(engine)
        async with engine.begin() as conn:
            sql = await conn.scalar(
                text(
                    "SELECT sql FROM sqlite_master WHERE name='ix_invocations_inflight'"
                )
            )
            assert "WHERE status IN ('ACCEPTED', 'RUNNING')" in sql

    client.portal.call(upgrade)


def test_cross_service_details(console, monkeypatch):
    client, monitor = console
    first, _, root = client.portal.call(seed, monitor)
    login_admin(client)
    key = VersionKey.of(first)
    call = uuid.uuid4()
    started = time.time() - 2
    monkeypatch.setattr(
        monitor.scheduler,
        "monitor",
        AsyncMock(
            return_value={
                "calls": [(key, "run", 1, started)],
                "pins": {key: 1},
                "pools": [],
            }
        ),
    )
    remote = AsyncMock(return_value=[(call, root, started)])
    monkeypatch.setattr(monitor.scheduler, "monitor_calls", remote)
    path = f"/admin/services/{first.service_id}/runtime"
    result = client.get(path).json()
    assert result["summary"]["cross_service"] == 1
    assert result["summary"]["longest_seconds"] >= 2
    details = client.get(
        path + "/invocations",
        params={
            "transport": "SERVICE",
            "revision_id": str(first.revision_id),
            "endpoint_id": "run",
        },
    ).json()
    assert details[0]["id"] == str(call) and details[0]["root_id"] == str(root)
    remote.assert_awaited_once_with(key, "run", 0, 50)


async def test_reaper_supplies_pool_stats_without_extra_actor_calls(monkeypatch):
    scheduler = ProfilePoolScheduler(Settings())
    scheduler.register_runtime_profile(
        environment_digest="env",
        profile_ref="etl@v1",
        worker_pool="default",
        runtime_env={},
    )
    status = AsyncMock(
        return_value={
            "state": "SHARED_IO",
            "active_io": 3,
            "versions": [{"service": "orders", "revision": "r1"}],
        }
    )
    scheduler._actors["env", 0] = SimpleNamespace(status=SimpleNamespace(remote=status))
    monkeypatch.setattr(scheduler, "_prepare_pool", AsyncMock())
    await scheduler.reap_idle_actors()
    sample = scheduler.pool_samples["env"]
    assert sample["total_actors"] == sample["hot_actors"] == 1
    assert sample["active_io"] == 3
    assert sample["loaded"] == [{"service": "orders", "revision": "r1", "replicas": 1}]
    status.assert_awaited_once()


def test_monitor_failure_cached_and_readiness_unchanged(console, monkeypatch):
    client, monitor = console
    login_admin(client)
    collect = AsyncMock(side_effect=TimeoutError)
    monkeypatch.setattr(monitor, "_collect", collect)
    assert client.get("/admin/runtime/overview").status_code == 503
    assert client.get("/admin/runtime/overview").status_code == 503
    assert collect.await_count == 1
    assert client.get("/health/ready").status_code == 200
    assert client.get("/v1/catalog").status_code == 200
