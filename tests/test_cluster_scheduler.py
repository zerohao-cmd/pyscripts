from __future__ import annotations

import asyncio
import time
import uuid
from dataclasses import replace
from unittest.mock import AsyncMock, Mock

import pytest
from asyncpg.pgproto.pgproto import UUID as PgUUID
from fastapi.testclient import TestClient
from pydantic import SecretStr
from ray.util.client.client_pickler import dumps_from_client
from ray.util.client.server.server_pickler import loads_from_client
from sqlalchemy.exc import SQLAlchemyError
from test_service_router import target

from pyscripts import cluster_scheduler as cluster
from pyscripts.api import create_app, get_session
from pyscripts.config import Settings
from pyscripts.runtime.output import ExecutionOutcome
from pyscripts.runtime.router import VersionKey


def pg_id():
    return PgUUID(str(uuid.uuid4()))


@pytest.fixture
def transport(monkeypatch):
    factory = Mock()
    monkeypatch.setattr(cluster.RouterActor, "options", lambda **kwargs: factory)
    monkeypatch.setattr(cluster.ray, "is_initialized", lambda: True)
    monkeypatch.setattr(cluster.ray, "kill", Mock())
    monkeypatch.setattr(cluster.ray_client, "ensure_ray", AsyncMock())

    def new_router(*args):
        router = Mock()
        for method in ("close", "publish", "monitor_calls", "in_use", "execute"):
            getattr(router, method).remote = AsyncMock()
        router.execute.remote.return_value = (ExecutionOutcome(succeeded=True), [])
        return router

    factory.remote.side_effect = new_router
    return factory


def remote_settings(**kwargs):
    return Settings(
        ray_address="ray://example.invalid:10001", grpc_enabled=False, **kwargs
    )


async def test_ray_wire_uses_only_standard_uuids(transport):
    scheduler = cluster.ClusterScheduler(remote_settings(), None, None)
    scheduler.start()
    route = replace(
        target("backend", "io"),
        service_id=pg_id(),
        revision_id=pg_id(),
        runtime_profile_version_id=pg_id(),
        config_version_id=pg_id(),
    )
    caller = pg_id()
    grants = {(caller, route.service_id, route.endpoint_id)}
    request = pg_id()
    assert b"asyncpg" in dumps_from_client(route, "test")
    await scheduler.publish_routes([route], grants)
    router = scheduler._router
    await scheduler.execute(route, request, {"x": 4})
    await scheduler.execute_grpc(route, request, b"grpc")
    await scheduler.in_use(route.service_id)
    await scheduler.monitor_calls(VersionKey.of(route), "run", 0, 10)
    for call in (
        transport.remote.call_args,
        router.publish.remote.call_args,
        *router.execute.remote.call_args_list,
        router.in_use.remote.call_args,
        router.monitor_calls.remote.call_args,
    ):
        packed = dumps_from_client((call.args, call.kwargs), "test")
        assert b"asyncpg" not in packed
        loads_from_client(packed, None)
    assert scheduler._registry.grants == grants
    assert VersionKey.of(scheduler._registry.routes["backend"]["run"]) == VersionKey.of(
        route
    )
    assert router.execute.remote.call_args.args[2] == request


@pytest.mark.parametrize("immediate", [True, False])
async def test_disconnect_fails_once_and_recovers_with_latest_routes(
    transport, immediate
):
    scheduler = cluster.ClusterScheduler(remote_settings(), None, None)
    scheduler.start()
    await scheduler.publish_routes([], set())
    first = scheduler._router
    assert scheduler.ready()
    if immediate:
        first.execute.remote = Mock(
            side_effect=Exception("Ray Client is not connected.")
        )
    else:
        first.execute.remote.side_effect = ConnectionError("data channel failed")
    with pytest.raises(cluster.RouterUnavailable):
        await scheduler.execute(target("backend", "io"), uuid.uuid4(), {})
    assert not scheduler.ready()
    first.execute.remote.assert_called_once()
    with pytest.raises(cluster.RouterUnavailable):
        await scheduler.monitor()
    with pytest.raises(cluster.RouterUnavailable):
        await scheduler.in_use(uuid.uuid4())
    assert transport.remote.call_count == 1
    current = replace(target("current", "io"), runtime_env={})
    await scheduler.publish_routes([current], set())
    second = scheduler._router
    assert second is not first and scheduler.ready()
    assert transport.remote.call_args.args[2].routes["current"]["run"] == current
    assert (
        cluster.ray_client.ensure_ray.call_args.kwargs["reset_generation"] is not None
    )
    second.execute.remote.assert_not_called()
    with pytest.raises(cluster.RouterUnavailable), scheduler._rpc(first):
        raise ConnectionError("late error from the old client")
    assert scheduler._router is second and scheduler.ready()


async def test_concurrent_requests_replace_stale_handles_once(transport, monkeypatch):
    scheduler = cluster.ClusterScheduler(remote_settings(), None, None)
    scheduler.start()
    await scheduler.publish_routes([], set())
    first = scheduler._router
    # Another component reconnected the shared client between publications.
    monkeypatch.setattr(cluster.ray_client, "_generation", scheduler._generation + 1)
    assert not scheduler.ready()
    results = await asyncio.gather(*(scheduler._connect() for _ in range(10)))
    assert transport.remote.call_count == 2
    assert all(
        handle is scheduler._router and handle is not first for handle in results
    )
    assert not scheduler.ready()
    await scheduler.publish_routes([], set())
    assert scheduler.ready()


def test_health_requires_recent_router_ack_and_database(transport, tmp_path):
    settings = remote_settings(
        database_url=SecretStr(f"sqlite+aiosqlite:///{tmp_path / 'readiness.db'}"),
        grpc_route_refresh_seconds=10,
    )
    app = create_app(settings)
    with TestClient(app) as client:
        scheduler = app.state.profile_scheduler
        assert client.get("/health/live").status_code == 200
        assert client.get("/health/ready").status_code == 503
        transport.remote.assert_not_called()
        client.portal.call(scheduler.publish_routes, [], set())
        assert client.get("/health/ready").status_code == 200
        router = scheduler._router
        router.publish.remote.assert_awaited_once()
        scheduler._ready_until = time.monotonic() - 1
        assert client.get("/health/ready").status_code == 503
        router.publish.remote.side_effect = TimeoutError
        with pytest.raises(TimeoutError):
            client.portal.call(scheduler.publish_routes, [], set())
        assert client.get("/health/ready").status_code == 503
        assert client.get("/health/live").status_code == 200
        router.publish.remote.side_effect = None
        client.portal.call(scheduler.publish_routes, [], set())
        assert client.get("/health/ready").status_code == 200

        def failed_session():
            session = AsyncMock()
            session.execute.side_effect = SQLAlchemyError("private DB information")
            return session

        app.dependency_overrides[get_session] = failed_session
        response = client.get("/health/ready")
        assert response.status_code == 503 and "private" not in response.text
        assert client.get("/health/live").status_code == 200
