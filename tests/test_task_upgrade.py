"""Regression cases for the synchronous gateway -> direct dispatch upgrade."""

import asyncio
import io
import os
import subprocess
import sys
import uuid
import zipfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import grpc
import pytest
from fastapi.testclient import TestClient
from oidc_provider import login_admin
from pydantic import SecretStr, ValidationError
from sqlalchemy import func, select, text, update
from test_service_calls import register
from test_tasks import SOURCE, Objects, create_token, enable_storage, settings
from test_tasks import wait as wait_for_result

from pyscripts.api import create_app
from pyscripts.cluster_scheduler import ClusterScheduler
from pyscripts.config import Settings
from pyscripts.db import (
    create_engine,
    create_schema,
    create_session_factory,
    session_scope,
)
from pyscripts.models import (
    Invocation,
    InvocationLog,
    TaskObject,
    TaskPayload,
    TaskRequest,
)
from pyscripts.runtime.directory import ProfilePoolScheduler
from pyscripts.runtime.loader import EndpointDefinition, VersionedRuntime
from pyscripts.storage import S3ArtifactStore
from pyscripts.tasks.payloads import PayloadStore, PayloadUnavailable, discard
from pyscripts.tasks.service import TaskError, TaskService


class LocalWorker:
    """Same capture and encoding as a worker, without starting another Ray cluster."""

    def __init__(self, path):
        self.runtime = VersionedRuntime(path)

    async def execute(self, target, key, params):
        return await self.runtime.execute(
            target.service_name,
            target.revision,
            target.endpoint_id,
            {
                "request_id": str(key),
                "service": target.service_name,
                "revision": target.revision,
                "endpoint": target.endpoint_id,
                "transport": "http",
                "_async_task": target.async_task,
            },
            params,
            artifact_uri=target.artifact_uri,
            artifact_digest=target.artifact_digest,
            endpoints=[
                EndpointDefinition.from_manifest(item)
                for item in target.endpoint_manifest
            ],
            capture=True,
        )


@pytest.fixture
def console(tmp_path):
    app = create_app(settings(tmp_path, invocation_timeout_seconds=0.1))
    with TestClient(app) as client:
        login_admin(client)
        service = register(client, tmp_path, "jobs", SOURCE)
        _, auth = create_token(client)
        enable_storage(app)
        yield client, service, auth


def submit(client, auth, value=1, endpoint="add", key=None):
    path = "/v1/tasks/" + str(key or uuid.uuid4())
    data = {"service": "jobs", "endpoint": endpoint, "params": {"value": value}}
    response = client.put(path, headers=auth, json=data)
    assert response.status_code in (200, 201), response.text
    return path


def test_timeout_without_ray_ack_keeps_guards_and_searchable_audit(
    console, monkeypatch
):
    client, sid, auth = console
    state = client.app.state
    scheduler = state.profile_scheduler
    assert isinstance(scheduler, ClusterScheduler)
    router = Mock()
    router.admit.remote = AsyncMock(return_value="one-use")

    async def block(*_):
        await asyncio.Event().wait()

    router.execute_reserved.remote = AsyncMock()
    router.wait_result.remote = AsyncMock(side_effect=block)
    router.cancel.remote = AsyncMock(side_effect=RuntimeError("lost ack"))
    monkeypatch.setattr(scheduler, "_connect", AsyncMock(return_value=router))
    monkeypatch.setattr(scheduler, "_existing", lambda: router)
    monkeypatch.setattr(scheduler, "in_use", AsyncMock(return_value=False))
    path = submit(client, auth)
    key = path.split("/")[-1]
    wait_for_result(client, path, auth)
    router.cancel.remote.assert_awaited_once()
    assert client.get(path, headers=auth).json()["error_code"] == "OUTCOME_UNKNOWN"
    assert submit(client, auth, key=key) == path
    router.execute_reserved.remote.assert_awaited_once()

    async def fill_history():
        async with session_scope(state.session_factory) as session:
            task = await session.get(Invocation, uuid.UUID(key))
            now = datetime.now(UTC) + timedelta(seconds=1)
            session.add_all(
                [
                    Invocation(
                        service_id=task.service_id,
                        revision_id=task.revision_id,
                        endpoint_id="add",
                        status="SUCCEEDED",
                        created_at=now,
                        started_at=now,
                        finished_at=now,
                    )
                    for _ in range(501)
                ]
            )
            await session.execute(
                update(TaskRequest).values(dedup_expires_at=now - timedelta(days=1))
            )

    client.portal.call(fill_history)
    url = "/admin/invocations"
    assert len(client.get(url + "?limit=500").json()) == 500
    assert client.get(url + "?limit=1&offset=501").json()[0]["id"] == key
    filtered = client.get(
        url,
        params={"needs_reconciliation": "true", "service_id": sid, "status": "FAILED"},
    ).json()
    assert [item["id"] for item in filtered] == [key]
    assert client.get(url + "?task_id=" + key).json() == filtered
    assert client.get("/admin/runtime/overview").json()["needs_reconciliation"] == 1
    client.portal.call(state.task_dispatcher.cleanup)
    assert client.get(path, headers=auth).status_code == 200
    assert client.post(f"/admin/services/{sid}/stop").is_success
    blocked = client.delete(f"/admin/services/{sid}")
    assert blocked.status_code == 409 and key in blocked.text
    for _ in range(2):
        assert client.post(f"/admin/tasks/{key}/reconcile").status_code == 204
        row = client.get(url + "?task_id=" + key).json()[0]
        assert (
            row["reconciled_by"]
            and row["reconciled_at"]
            and not row["needs_reconciliation"]
        )
    client.portal.call(state.task_dispatcher.cleanup)
    assert client.get(path, headers=auth).status_code == 404


@pytest.mark.parametrize("endpoint", ["add", "check"])
def test_saturated_admission_is_separate_from_execution_timeout(
    console, endpoint, monkeypatch
):
    client, sid, auth = console
    state = client.app.state
    config = state.settings.model_copy(update={"actor_queue_timeout_seconds": 0.2})
    scheduler = ProfilePoolScheduler(config)
    state.profile_scheduler = scheduler
    monkeypatch.setattr(scheduler, "_ensure_ray", AsyncMock())
    monkeypatch.setattr(
        scheduler, "_register_profile", lambda _: SimpleNamespace(key="busy")
    )
    scheduler._compute_limits["busy"] = asyncio.BoundedSemaphore(0)

    async def wait_io(*args):
        await asyncio.Event().wait()

    monkeypatch.setattr(scheduler, "reserve", wait_io)
    path = "/v1/tasks/" + str(uuid.uuid4())
    body = {"service": "jobs", "endpoint": endpoint, "params": {"value": 1}}
    result = client.put(path, headers=auth, json=body)
    assert (
        result.status_code == 429
        and result.json()["error_code"] == "ADMISSION_REJECTED"
    )
    info = client.get(path, headers=auth).json()
    assert info["started_at"] is None and info["status"] == "FAILED"
    assert client.put(path, headers=auth, json=body).json() == info
    summary = client.get(f"/admin/services/{sid}/runtime").json()["summary"]
    assert summary["running"] == summary["queued"] == 0


def test_sync_parameter_collisions_and_error_output(tmp_path):
    app = create_app(settings(tmp_path))
    with TestClient(app) as client:
        login_admin(client)
        sid = register(
            client,
            tmp_path,
            "jobs",
            """
@hook(io_types=[IOType.Rest])
def special(log_mode: Int64, log_retention_count: Int64, task_id: Int64) -> Int64:
    print("captured")
    return "wrong" if task_id < 0 else log_mode + log_retention_count + task_id
""",
        )
        _, auth = create_token(client)
        client.app.state.profile_scheduler = LocalWorker(tmp_path / "worker")
        service_url = "/admin/services/" + sid
        assert client.patch(
            service_url + "/endpoints/special/invocation-policy",
            json={"retention_count": 11},
        ).is_success
        endpoint = client.get(service_url).json()["endpoints"][0]
        assert (
            endpoint["log_mode"] == endpoint["log_retention_count"] == {"type": "Int64"}
        )
        assert endpoint["$invocation_policy"] == {
            "retention_count": 11,
        }
        params = {"log_mode": 3, "log_retention_count": 2, "task_id": 1}
        url = "/v1/services/jobs/special"
        first = client.post(url, headers=auth, json=params).json()
        assert first["result"] == 6 and first["logs"][0]["content"] == "captured\n"
        enable_storage(app)
        assert first["request_id"] == first["task_id"] != params["task_id"]
        params["task_id"] = -1
        failed = client.post(url, headers=auth, json=params).json()
        assert (
            failed["status"] == "FAILED"
            and failed["logs"][0]["content"] == "captured\n"
        )
        key = str(uuid.uuid4())
        assert (
            client.put(
                "/v1/tasks/" + key,
                json={"service": "jobs", "endpoint": "special", "params": params},
                headers=auth,
            ).status_code
            == 201
        )
        wait_for_result(client, "/v1/tasks/" + key, auth)
        assert (
            client.get("/v1/tasks/" + key, headers=auth).json()["error_code"]
            == "RESULT_ENCODING_FAILED"
        )
        assert client.get("/admin/invocations/" + key + "/logs").json() == []
        failure = client.get("/v1/tasks/" + key + "/result", headers=auth).json()
        assert (
            failure["status"] == "FAILED"
            and failure["logs"][0]["content"] == "captured\n"
        )


def test_migration_legacy_prune_and_drain_mode(console, tmp_path):
    client, sid, auth = console
    app = client.app
    app.state.profile_scheduler = LocalWorker(tmp_path / "local")
    paths = []
    for value in (1, 2):
        paths.append(submit(client, auth, value))
        wait_for_result(client, paths[-1], auth)

    async def old_prune():
        await create_schema(app.state.engine)
        async with session_scope(app.state.session_factory) as session:
            # Previous gateway has no async_task filter.
            await session.execute(
                text("""DELETE FROM invocations WHERE id IN
             (SELECT id FROM invocations WHERE status = 'SUCCEEDED'
              ORDER BY started_at DESC, id DESC LIMIT -1 OFFSET 1)""")
            )

    client.portal.call(old_prune)
    app.state.tasks.settings = app.state.settings.model_copy(
        update={"task_submission_enabled": False}
    )
    for value, path in enumerate(paths, 1):
        assert client.get(path + "/result", headers=auth).json()["result"] == value + 2
        assert submit(client, auth, value, key=path.split("/")[-1]) == path
    response = client.put(
        "/v1/tasks/" + str(uuid.uuid4()),
        headers=auth,
        json={"service": "jobs", "endpoint": "add", "params": {"value": 1}},
    )
    assert (
        response.status_code == 503
        and response.json()["error_code"] == "SUBMISSION_DISABLED"
    )
    assert (
        client.post("/v1/services/jobs/add", headers=auth, json={"value": 2}).json()[
            "result"
        ]
        == 4
    )
    assert client.post("/admin/services/" + sid + "/stop").is_success
    assert client.delete("/admin/services/" + sid).is_success
    assert client.get(paths[0], headers=auth).status_code == 410


def test_no_inputs_or_inline_outputs_even_for_large_requests(console):
    client, _, auth = console
    state = client.app.state
    objects = enable_storage(client.app)
    calls = []
    release = asyncio.Event()

    class Worker:
        async def execute(self, target, key, params):
            calls.append(params)
            await release.wait()
            return 77

    state.profile_scheduler = Worker()
    api = state.tasks

    async def run():
        owner = await api.authenticate(auth["Authorization"])
        for name, code in [("missing", 404), ("jobs", 422)]:
            with pytest.raises(TaskError) as exc:
                await api.submit(
                    owner, uuid.uuid4(), name, "add", b'{"value":"not-number"}'
                )
            assert exc.value.status == code
        data = b'{"value":456789}' + b" " * 262144
        key = uuid.uuid4()
        _, created = await api.submit(owner, key, "jobs", "add", data)
        assert created
        async with state.session_factory() as session:
            assert not await session.scalar(
                select(func.count()).select_from(TaskObject)
            )
            assert not await session.scalar(
                select(func.count()).select_from(TaskPayload)
            )
            assert (await session.get(TaskRequest, key)).request_digest
        assert not objects.uploads
        release.set()
        await asyncio.gather(
            *(job for job, _ in state.task_dispatcher.running.values())
        )
        assert calls == [{"value": 456789}]
        assert len(objects.uploads) == 1 and b"456789" not in objects.uploads[0]
        async with state.session_factory() as session:
            saved = (await session.scalars(select(TaskPayload))).one()
            assert saved.kind == "REST" and saved.data is None and saved.object_key
        with pytest.raises(ValueError):
            await api.payloads.prepare(key, "INPUT", data)

    client.portal.call(run)


async def test_existing_objects_read_after_limit_decrease_and_partial_delete(tmp_path):
    cfg = settings(tmp_path, object_store_bucket="private")
    engine = create_engine(cfg)
    await create_schema(engine)
    factory = create_session_factory(engine)
    client = Objects()
    store = S3ArtifactStore(cfg, client)
    writer = PayloadStore(factory, store, cfg)
    reader = PayloadStore(
        factory, store, cfg.model_copy(update={"task_max_bytes": 2048})
    )
    try:
        value = b"a" * 4096
        payload = await writer.prepare(uuid.uuid4(), "REST", value)
        assert await reader.read(payload) == value
        payload.size_bytes = None
        assert await reader.read(payload) == value
        with pytest.raises(ValueError):
            await reader.prepare(uuid.uuid4(), "REST", value)
        await writer.prepare(uuid.uuid4(), "GRPC", value)

        async def expire():
            async with session_scope(factory) as session:
                await session.execute(
                    update(TaskObject).values(
                        collect_after=datetime.now(UTC) - timedelta(minutes=1),
                        retry_at=None,
                    )
                )

        await expire()
        client.fail.add(payload.object_key)
        with pytest.raises(PayloadUnavailable):
            await writer.collect()
        assert len(client.deletes) == 1 and len(client.deletes[0]) == 2
        async with factory() as session:
            assert list(await session.scalars(select(TaskObject.key))) == [
                payload.object_key
            ]
        client.fail.clear()
        await expire()
        await writer.collect()
        assert not client.data
    finally:
        await engine.dispose()


def test_codeconfig_task_settings_and_ttl(console, platform_config, monkeypatch):
    client, _, auth = console
    assert Settings().invocation_log_max_bytes == 65536
    for name, value in (
        ("RESULT_TTL_HOURS", 2),
        ("DEDUP_TTL_HOURS", 4),
        ("CLEANUP_INTERVAL_SECONDS", 19),
    ):
        monkeypatch.setitem(platform_config, "PYSCRIPTS_TASK_" + name, str(value))
    cfg = Settings()
    assert cfg.task_cleanup_interval_seconds == 19
    with pytest.raises(ValidationError):
        Settings(task_result_ttl_hours=5)
    state = client.app.state
    dispatcher = state.task_dispatcher
    state.tasks.settings = dispatcher.settings = cfg
    start = datetime.now(UTC)
    state.profile_scheduler = SimpleNamespace(execute=AsyncMock(return_value=3))
    key = submit(client, auth)
    wait_for_result(client, key, auth)
    info = client.get(key, headers=auth).json()
    for field, hours in (("result_expires_at", 2), ("dedup_expires_at", 4)):
        assert (
            abs(
                (datetime.fromisoformat(info[field]) - start).total_seconds()
                - 3600 * hours
            )
            < 5
        )


async def test_slow_cleanup_does_not_delay_recovery_or_readiness(tmp_path, monkeypatch):
    from pyscripts.tasks import dispatcher as module

    cfg = settings(tmp_path, task_cleanup_interval_seconds=1)
    engine = create_engine(cfg)
    await create_schema(engine)
    api = TaskService(create_session_factory(engine), cfg, None)
    dispatcher = module.TaskDispatcher(api, Mock)
    blocked = asyncio.Event()
    entered = asyncio.Event()
    recovered = asyncio.Event()

    async def slow():
        entered.set()
        await blocked.wait()

    async def recover():
        if entered.is_set():
            recovered.set()

    monkeypatch.setattr(module, "CHECK_INTERVAL", 0.02)
    monkeypatch.setattr(api.payloads, "collect", slow)
    monkeypatch.setattr(dispatcher, "recover", recover)
    dispatcher.start()
    try:
        await asyncio.wait_for(recovered.wait(), 2)
        assert dispatcher.healthy()
        dispatcher.failures["objects"] = 3
        assert not dispatcher.metrics()["cleanup_healthy"] and dispatcher.healthy()
        assert "poll" not in dispatcher.failures
        dispatcher.last_ok["recover"] = datetime.now(UTC) - timedelta(minutes=2)
        assert not dispatcher.healthy()
        dispatcher._success("recover")
        assert dispatcher.healthy()
    finally:
        await dispatcher.close()
        await engine.dispose()


@pytest.mark.skipif(
    not os.environ.get("PYSCRIPTS_TEST_POSTGRES_URL"),
    reason="needs isolated PostgreSQL",
)
async def test_postgres_large_discard_and_schema_guard():
    cfg = Settings(database_url=SecretStr(os.environ["PYSCRIPTS_TEST_POSTGRES_URL"]))
    engine = create_engine(cfg)
    prefix = uuid.uuid4().hex
    try:
        await create_schema(engine)
        async with create_session_factory(engine)() as session:
            # Use real keys and always roll back this transaction.
            await session.execute(
                text("""INSERT INTO task_requests
              (task_id, owner_token_id, request_digest, formats, format_errors, deleted,
               needs_reconciliation)
              SELECT md5(:p || i::text)::uuid, gen_random_uuid(), :p, '[]','{}',false,
              false FROM generate_series(1,32768) i"""),
                {"p": prefix},
            )
            await session.execute(
                text("""INSERT INTO task_payloads(task_id,kind,digest,object_key)
              SELECT md5(:p || i::text)::uuid,'REST',:p, :p || i::text
              FROM generate_series(1,32768) i"""),
                {"p": prefix},
            )
            await session.execute(
                text("""INSERT INTO task_objects(key)
              SELECT :p || i::text FROM generate_series(1,32768) i"""),
                {"p": prefix},
            )
            await discard(session, TaskPayload.digest == prefix)
            assert (
                await session.scalar(
                    select(func.count())
                    .select_from(TaskObject)
                    .where(
                        TaskObject.key.startswith(prefix),
                        TaskObject.collect_after.is_not(None),
                    )
                )
                == 32768
            )
            await session.rollback()
    finally:
        await engine.dispose()


def test_frozen_pre_task_grpc_client_and_protobuf_floor(tmp_path, monkeypatch):
    import tomllib
    from importlib import import_module

    from packaging.requirements import Requirement

    from pyscripts.tasks.pyscripts_tasks.v1 import tasks_pb2

    root = Path(__file__).parent
    requirements = tomllib.loads((root.parent / "pyproject.toml").read_text())[
        "project"
    ]["dependencies"]
    spec = next(Requirement(r) for r in requirements if r.startswith("protobuf"))
    assert "6.33.6" not in spec.specifier
    assert "7.35.1" in spec.specifier
    assert tasks_pb2.TaskRef(task_id="x").task_id == "x"
    cfg = settings(tmp_path)
    with TestClient(create_app(cfg)) as client:
        login_admin(client)
        sid = register(
            client,
            tmp_path,
            "jobs",
            """
@hook(io_types=[IOType.Rest, IOType.Grpc])
def echo(value: Int64) -> Int64:
    print("hello")
    return value+2
""",
        )
        _, auth = create_token(client)
        old = (
            (root / "fixtures/jobs_legacy.proto")
            .read_text()
            .replace("0" * 32, uuid.UUID(sid).hex)
        )
        url = client.get("/v1/services/jobs/grpc-contract").json()["proto_bundle_url"]
        with zipfile.ZipFile(io.BytesIO(client.get(url).content)) as z:
            assert [
                z.read(f).decode() for f in z.namelist() if f.endswith("service.proto")
            ] == [old]
        (tmp_path / "legacy.proto").write_text(old)
        subprocess.run(
            [
                sys.executable,
                "-m",
                "grpc_tools.protoc",
                "-I.",
                "--python_out=.",
                "--grpc_python_out=.",
                "legacy.proto",
            ],
            cwd=tmp_path,
            check=True,
        )
        monkeypatch.syspath_prepend(str(tmp_path))
        message = import_module("legacy_pb2")
        stub = import_module("legacy_pb2_grpc")
        # Run an unmodified pre-task stub against the dynamic gRPC server.
        target = client.app.state.profile_scheduler
        worker = LocalWorker(tmp_path / "local")

        async def execute_grpc(route, key, payload):
            return await worker.runtime.execute_grpc(
                route.service_name,
                route.revision,
                route.endpoint_id,
                {
                    "request_id": str(key),
                    "service": route.service_name,
                    "revision": route.revision,
                    "endpoint": route.endpoint_id,
                    "transport": "grpc",
                },
                payload,
                artifact_uri=route.artifact_uri,
                artifact_digest=route.artifact_digest,
                endpoints=[
                    EndpointDefinition.from_manifest(e) for e in route.endpoint_manifest
                ],
                capture=True,
            )

        monkeypatch.setattr(target, "execute_grpc", execute_grpc)
        port = client.app.state.grpc_gateway.bound_port
        with grpc.insecure_channel(f"127.0.0.1:{port}") as channel:
            reply, call = stub.JobsServiceStub(channel).Echo.with_call(
                message.EchoRequest(value=4),
                metadata=(("authorization", auth["Authorization"]),),
                timeout=10,
            )
            assert reply.result == 6 and reply.execution.status == 1
            assert (
                reply.execution.request_id
                == dict(call.trailing_metadata())["pyscripts-request-id"]
            )


def test_pre_task_database_migration_and_strict_sync_response(tmp_path):
    """Emulate the original table shapes, including a published service and token."""
    config = settings(tmp_path, sync_rest_task_id=False)
    path = "/v1/services/jobs/add"
    with TestClient(create_app(config)) as client:
        login_admin(client)
        register(client, tmp_path, "jobs", SOURCE)
        _, auth = create_token(client)
        app = client.app
        app.state.profile_scheduler = LocalWorker(tmp_path / "original")
        schema = client.get("/openapi.json").json()["components"]["schemas"]
        assert "task_id" not in schema["LegacyInvocationResponse"]["properties"]
        old = client.post(path, headers=auth, json={"value": 1}).json()
        assert set(old) == {
            "request_id",
            "service",
            "revision",
            "result",
            "error",
            "status",
            "logs",
            "log_bytes",
            "logs_truncated",
        }

    import sqlite3

    with sqlite3.connect(tmp_path / "data.db") as db:
        db.executescript("""
            DROP TRIGGER protect_task_history;
            DROP INDEX ix_invocations_sync_history;
            DROP INDEX ix_invocations_recent;
            ALTER TABLE invocations DROP COLUMN async_task;
            DROP TABLE task_schema;
            DROP TABLE task_payloads;
            DROP TABLE task_requests;
            DROP TABLE task_contracts;
            DROP TABLE task_objects;
        """)
    with TestClient(
        create_app(config.model_copy(update={"sync_rest_task_id": True}))
    ) as client:
        login_admin(client)
        client.app.state.profile_scheduler = LocalWorker(tmp_path / "upgraded")
        row = client.get("/admin/invocations?task_id=" + old["request_id"]).json()[0]
        assert row["async_task"] is False and row["status"] == "SUCCEEDED"
        result = client.post(path, headers=auth, json={"value": 1}).json()
        assert result["result"] == old["result"] == 3
        assert result["task_id"] == result["request_id"]
        enable_storage(client.app)
        task = submit(client, auth)
        wait_for_result(client, task, auth)
        assert client.get(task + "/result", headers=auth).json()["result"] == 3


def test_confirmed_timeout_and_readiness(console, monkeypatch):
    client, _, auth = console
    state = client.app.state
    scheduler = state.profile_scheduler
    router = Mock()
    router.admit.remote = AsyncMock(return_value="ticket")

    async def wait(*args):
        await asyncio.Event().wait()

    router.execute_reserved.remote = AsyncMock()
    router.wait_result.remote = AsyncMock(side_effect=wait)
    router.cancel.remote = AsyncMock(return_value=[])
    monkeypatch.setattr(scheduler, "_connect", AsyncMock(return_value=router))
    monkeypatch.setattr(scheduler, "_existing", lambda: router)
    path = submit(client, auth)
    assert wait_for_result(client, path, auth)["error_code"] == "EXECUTION_TIMEOUT"
    assert not client.get("/admin/invocations").json()[0]["needs_reconciliation"]
    d = state.task_dispatcher
    d.failures["cleanup"] = 3
    assert client.get("/health/ready").is_success
    assert not client.get("/admin/runtime/overview").json()["dispatcher"][
        "cleanup_healthy"
    ]
    d.failures["recover"] = 3
    assert client.get("/health/ready").status_code == 503
    d._success("recover")
    assert client.get("/health/ready").is_success


def test_disconnect_during_admission_does_not_cancel_dispatch(console, monkeypatch):
    """A caller can disappear even before the Router has consumed its ticket."""
    client, sid, auth = console
    state = client.app.state
    scheduler = state.profile_scheduler
    key = uuid.uuid4()

    async def run():
        from pyscripts.runtime.output import ExecutionOutcome

        router = Mock()
        admitting, release, accepted, finish = (asyncio.Event() for _ in range(4))

        async def reserve(*_):
            admitting.set()
            await release.wait()
            return "one-use"

        async def acknowledge(*_):
            accepted.set()

        async def result(*_):
            await finish.wait()
            return ExecutionOutcome(True, 5), []

        router.admit.remote = AsyncMock(side_effect=reserve)
        router.execute_reserved.remote = AsyncMock(side_effect=acknowledge)
        router.wait_result.remote = AsyncMock(side_effect=result)
        monkeypatch.setattr(scheduler, "_connect", AsyncMock(return_value=router))
        api = state.tasks
        owner = await api.authenticate(auth["Authorization"])
        args = owner, key, "jobs", "add", b'{"value":3}'
        caller = asyncio.create_task(api.submit(*args))
        await asyncio.wait_for(admitting.wait(), 2)
        assert not caller.done()
        assert (await api.get_status(owner, key)).status.value == "ACCEPTED"
        async with session_scope(state.session_factory) as session:
            await session.execute(
                update(Invocation)
                .where(Invocation.id == key)
                .values(created_at=datetime.now(UTC) - timedelta(minutes=6))
            )
        summary = (await state.monitor.snapshot()).services[uuid.UUID(sid)].summary
        assert summary.running == 0 and summary.queued == 1
        assert summary.longest_seconds == 0 and summary.longest_queue_seconds >= 360
        caller.cancel()
        with pytest.raises(asyncio.CancelledError):
            await caller
        # Admission may take longer than the execution budget.
        await asyncio.sleep(0.15)
        assert (await api.submit(*args))[0].started_at is None
        release.set()
        await asyncio.wait_for(accepted.wait(), 2)
        assert (await api.get_status(owner, key)).status.value == "RUNNING"
        finish.set()
        await asyncio.gather(
            *(job for job, _ in state.task_dispatcher.running.values())
        )
        assert (await api.submit(*args))[0].status.value == "SUCCEEDED"
        router.execute_reserved.remote.assert_awaited_once()
        router.wait_result.remote.assert_awaited_once()

    client.portal.call(run)


def test_lost_ray_dispatch_ack_is_unknown_and_not_replayed(console, monkeypatch):
    client, _, auth = console
    state = client.app.state
    router = Mock()
    router.admit.remote = AsyncMock(return_value="ticket")
    router.execute_reserved.remote = AsyncMock(side_effect=ConnectionError("ack lost"))
    monkeypatch.setattr(
        state.profile_scheduler, "_connect", AsyncMock(return_value=router)
    )
    key = str(uuid.uuid4())
    url = "/v1/tasks/" + key
    body = {"service": "jobs", "endpoint": "add", "params": {"value": 2}}
    lost = client.put(url, headers=auth, json=body)
    assert lost.status_code == 503 and lost.json()["error_code"] == "OUTCOME_UNKNOWN"
    info = client.get(url, headers=auth).json()
    assert info["status"] == "FAILED" and info["error_code"] == "OUTCOME_UNKNOWN"
    assert client.put(url, headers=auth, json=body).json() == info
    scoped = "/v1/services/jobs/add/" + key
    assert client.put(scoped, headers=auth, json=body["params"]).json() == info
    assert client.get(scoped + "/result", headers=auth).json()["error_code"] == "OUTCOME_UNKNOWN"
    assert client.get("/admin/invocations?task_id=" + key).json()[0][
        "needs_reconciliation"
    ]
    router.execute_reserved.remote.assert_awaited_once()


def test_s3_failure_never_replays_or_affects_sync(console, monkeypatch):
    client, _, auth = console
    state = client.app.state
    calls = []

    async def echo(target, key, data):
        calls.append(key)
        return 3

    state.profile_scheduler = SimpleNamespace(execute=echo, ready=lambda: True)
    state.tasks.payloads.store = None
    url = "/v1/tasks/" + str(uuid.uuid4())
    body = {"service": "jobs", "endpoint": "add", "params": {"value": 1}}
    assert client.put(url, headers=auth, json=body).status_code == 503
    assert client.get(url, headers=auth).status_code == 404
    assert client.get("/health/ready").is_success and not calls
    assert (
        client.post("/v1/services/jobs/add", headers=auth, json=body["params"]).json()[
            "result"
        ]
        == 3
    )
    objects = enable_storage(client.app)
    fail = Mock(side_effect=OSError("storage unavailable"))
    monkeypatch.setattr(objects, "put_object", fail)
    assert client.put(url, headers=auth, json=body).status_code == 201
    info = wait_for_result(client, url, auth)
    assert info["status"] == "FAILED" and info["error_code"] == "RESULT_STORAGE_FAILED"
    assert not info["available_formats"]
    assert client.put(url, headers=auth, json=body).json() == info
    assert fail.call_count == 3 and len(calls) == 2
    assert (
        client.put(
            "/v1/tasks/" + str(uuid.uuid4()), headers=auth, json=body
        ).status_code
        == 503
    )
    assert (
        client.post("/v1/services/jobs/add", headers=auth, json=body["params"]).json()[
            "result"
        ]
        == 3
    )
    assert client.get("/health/ready").is_success

    async def check_db():
        async with state.session_factory() as session:
            assert not await session.scalar(
                select(func.count()).select_from(TaskPayload)
            )
            assert not await session.scalar(
                select(func.count()).select_from(InvocationLog)
            )

    client.portal.call(check_db)


def test_output_limits_redaction_and_error_detail(console, tmp_path):
    client, _, auth = console
    state = client.app.state
    register(
        client,
        tmp_path,
        "verbose",
        """
@hook(io_types=[IOType.Rest])
def noisy(value: Int64) -> Int64:
    import sys
    print("Bearer not-for-the-client", file=sys.stderr)
    print("大" * 1000000)
    print("too late")
    raise ValueError("password=unavailable " + "好"*30000)
""",
    )
    state.profile_scheduler = LocalWorker(tmp_path / "worker")
    data = {"value": 1}
    sync = client.post("/v1/services/verbose/noisy", headers=auth, json=data).json()
    path = "/v1/tasks/" + str(uuid.uuid4())
    assert (
        client.put(
            path,
            headers=auth,
            json={"service": "verbose", "endpoint": "noisy", "params": data},
        ).status_code
        == 201
    )
    status = wait_for_result(client, path, auth)
    assert len(status["error"]) <= 512 and "unavailable" not in status["error"]
    assert "logs" not in status and "error_detail" not in status
    for body in (sync, client.get(path + "/result", headers=auth).json()):
        assert body["status"] == "FAILED" and body["logs_truncated"]
        output = "".join(c["content"] for c in body["logs"])
        assert 65533 <= len(output.encode()) == body["log_bytes"] <= 65536
        assert "too late" not in output and "not-for-the-client" not in output
        assert "unavailable" not in str(body)
        assert (
            "ValueError" in body["error_detail"]
            and str(tmp_path) not in body["error_detail"]
        )
        assert len(body["error_detail"].encode()) <= 16384
        assert (
            client.get("/admin/invocations/" + body["request_id"] + "/logs").json()
            == []
        )


def test_bounded_capture_handles_many_small_prints_and_split_secrets():
    from sc_hook._config import ConfigSnapshot

    from pyscripts.runtime.output import CaptureBuffer, ExecutionOutcome, sanitize

    capture = CaptureBuffer(65536, 256)
    capture.write("STDOUT", "x" * 254 + "sen")
    capture.write("STDOUT", "sitive\n")
    capture.write("STDERR", "token=bad-value\n")
    capture.write("STDOUT", "\n" * 1000000)
    snapshot = ConfigSnapshot("v1", None, (("service.key", "sensitive"),))
    sanitized = sanitize(ExecutionOutcome.success(1, capture), snapshot)
    logs = "".join(c.content for c in sanitized.logs)
    assert sanitized.logs_truncated and len(sanitized.logs) < 512
    assert "sensitive" not in logs and "bad-value" not in logs
    assert len(logs.encode()) == 65536


def test_legacy_inline_results_and_orphaned_queue_migrate_without_replay(tmp_path):
    import hashlib
    import sqlite3

    cfg = settings(tmp_path)
    with TestClient(create_app(cfg)) as client:
        login_admin(client)
        register(client, tmp_path, "jobs", SOURCE)
        _, auth = create_token(client)
        enable_storage(client.app)
        client.app.state.profile_scheduler = LocalWorker(tmp_path / "worker")
        paths = [submit(client, auth, i) for i in (1, 2)]
        for path in paths:
            wait_for_result(client, path, auth)
    saved, orphan = [uuid.UUID(p.split("/")[-1]).hex for p in paths]
    with sqlite3.connect(tmp_path / "data.db") as db:
        db.executescript("""
        DROP TABLE task_schema;
        DROP INDEX ix_task_requests_check_after;
        ALTER TABLE task_requests DROP COLUMN check_after;
        ALTER TABLE task_requests DROP COLUMN dispatch_id;
        CREATE TABLE task_queue(id INTEGER PRIMARY KEY,schema_version INTEGER,waiting INTEGER);
        INSERT INTO task_queue VALUES(1,1,1);
        ALTER TABLE task_requests ADD COLUMN queue_until DATETIME NOT NULL DEFAULT '2026-04-01';
        ALTER TABLE task_requests ADD COLUMN lease_epoch INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE task_requests ADD COLUMN next_run_at DATETIME;
        ALTER TABLE task_requests ADD COLUMN lease_until DATETIME;
        ALTER TABLE task_requests ADD COLUMN lease_owner CHAR(32);
        CREATE INDEX ix_task_requests_next_run_at ON task_requests(next_run_at);
        CREATE INDEX ix_task_requests_lease_until ON task_requests(lease_until);
        DELETE FROM task_payloads;
        DELETE FROM task_objects;
        """)
        db.execute(
            "UPDATE invocations SET status='ACCEPTED',started_at=NULL,finished_at=NULL WHERE id=?",
            (orphan,),
        )
        db.execute(
            """UPDATE task_requests SET next_run_at=CURRENT_TIMESTAMP,formats='[]',
                      result_expires_at=NULL,cleanup_at=NULL,dedup_expires_at=NULL WHERE task_id=?""",
            (orphan,),
        )
        for key, kind, data in [
            (saved, "REST", b'{"legacy":true}'),
            (orphan, "INPUT", b'{"value":2}'),
        ]:
            db.execute(
                "INSERT INTO task_payloads (task_id,kind,digest,data) VALUES(?,?,?,?)",
                (key, kind, hashlib.sha256(data).hexdigest(), data),
            )
    with TestClient(create_app(cfg)) as client:
        state = client.app.state
        state.profile_scheduler = SimpleNamespace(execute=AsyncMock())
        client.portal.call(create_schema, state.engine)
        client.portal.call(state.task_dispatcher.recover)
        assert client.get(paths[0] + "/result", headers=auth).json() == {"legacy": True}
        assert (
            client.get(paths[1], headers=auth).json()["error_code"] == "OUTCOME_UNKNOWN"
        )
        assert submit(client, auth, 2, key=paths[1].split("/")[-1]) == paths[1]
        state.profile_scheduler.execute.assert_not_called()

        async def expire():
            async with session_scope(state.session_factory) as session:
                assert (
                    await session.scalar(
                        text("SELECT count(*) FROM legacy_task_schedule")
                    )
                    == 2
                )
                assert (
                    await session.scalar(select(func.count()).select_from(TaskPayload))
                    == 2
                )
                past = datetime.now(UTC) - timedelta(minutes=1)
                await session.execute(
                    update(TaskRequest).values(result_expires_at=past, cleanup_at=past)
                )
            await state.task_dispatcher.cleanup()
            async with state.session_factory() as session:
                assert not await session.scalar(
                    select(func.count()).select_from(TaskPayload)
                )

        client.portal.call(expire)
        assert client.get(paths[0] + "/result", headers=auth).status_code == 410


@pytest.mark.skipif(
    not os.environ.get("PYSCRIPTS_TEST_POSTGRES_URL"),
    reason="needs isolated PostgreSQL",
)
async def test_postgres_offline_queue_upgrade_is_repeatable_and_keeps_results():
    from pyscripts.db import _create_and_upgrade_schema

    cfg = Settings(database_url=SecretStr(os.environ["PYSCRIPTS_TEST_POSTGRES_URL"]))
    engine = create_engine(cfg)
    schema = "legacy_" + uuid.uuid4().hex
    try:
        async with engine.connect() as conn:
            # PostgreSQL transactional DDL: discard this isolated schema on exit.
            await conn.exec_driver_sql(f"CREATE SCHEMA {schema}")
            await conn.exec_driver_sql(f"SET LOCAL search_path TO {schema}")
            await conn.run_sync(_create_and_upgrade_schema)
            for statement in (
                "DROP TABLE task_schema",
                "CREATE TABLE task_queue(id INTEGER PRIMARY KEY, schema_version INTEGER, waiting INTEGER)",
                "INSERT INTO task_queue VALUES (1,1,0)",
                """ALTER TABLE task_requests
                   DROP COLUMN check_after, DROP COLUMN dispatch_id,
                   ADD COLUMN queue_until TIMESTAMPTZ NOT NULL,
                   ADD COLUMN lease_epoch INTEGER NOT NULL,
                   ADD COLUMN next_run_at TIMESTAMPTZ,
                   ADD COLUMN lease_until TIMESTAMPTZ,
                   ADD COLUMN lease_owner UUID""",
                "CREATE INDEX ix_task_requests_next_run_at ON task_requests(next_run_at)",
                "CREATE INDEX ix_task_requests_lease_until ON task_requests(lease_until)",
                """INSERT INTO task_requests(task_id,owner_token_id,request_digest,formats,
                   format_errors,deleted,needs_reconciliation,queue_until,lease_epoch)
                   VALUES (gen_random_uuid(),gen_random_uuid(),'demo','["REST"]','{}',false,false,now(),3)""",
                """INSERT INTO task_payloads(task_id,kind,digest,data)
                   SELECT task_id,'REST','demo','saved'::bytea FROM task_requests""",
            ):
                await conn.exec_driver_sql(statement)
            for _ in range(2):
                await conn.run_sync(_create_and_upgrade_schema)
            assert (
                await conn.scalar(text("SELECT lease_epoch FROM legacy_task_schedule"))
                == 3
            )
            assert await conn.scalar(text("SELECT data FROM task_payloads")) == b"saved"
            assert await conn.scalar(text("SELECT version FROM task_schema")) == 2
            assert await conn.scalar(text("SELECT schema_version FROM task_queue")) == 2
            await conn.rollback()
    finally:
        await engine.dispose()
