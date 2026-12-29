"""Transport, retry, storage and recovery regressions for client-owned task IDs."""

import asyncio
import io
import os
import subprocess
import sys
import time
import uuid
import zipfile
from datetime import UTC, datetime, timedelta

import grpc
import pytest
import ray
from fastapi.testclient import TestClient
from oidc_provider import login_admin
from pydantic import SecretStr
from sqlalchemy import func, select, update
from test_service_calls import register

from pyscripts.api import create_app
from pyscripts.config import Settings
from pyscripts.db import (
    create_engine,
    create_schema,
    create_session_factory,
    session_scope,
)
from pyscripts.models import (
    InvocationExecution,
    InvocationLog,
    TaskPayload,
    TaskRequest,
)
from pyscripts.repository import PlatformRepository
from pyscripts.runtime.output import CapturedLogChunk, ExecutionOutcome
from pyscripts.schemas import CreateServiceRequest, ResolvedRevisionRequest
from pyscripts.tasks.dispatcher import TaskDispatcher
from pyscripts.tasks.service import TaskError, TaskService

SOURCE = """
@hook(io_types=[IOType.Rest, IOType.Grpc])
def add(value: Int64) -> Int64:
    print("hidden stdout")
    if value < 0:
        raise ValueError("negative\\nprivate details")
    return value + 2

@hook(io_types=[IOType.Rest, IOType.Grpc])
async def check(value: Int64) -> Int64:
    print("hidden stdout")
    if value < 0:
        raise ValueError("negative")
    return value + 2
"""


def settings(tmp_path, **kwargs):
    return Settings(
        database_url=SecretStr(f"sqlite+aiosqlite:///{tmp_path / 'data.db'}"),
        contract_cache_root=tmp_path / "contracts",
        actor_cache_root=tmp_path / "workers",
        require_registered_runtime_profiles=False,
        ray_use_label_selector=False,
        grpc_host="127.0.0.1",
        grpc_port=0,
        **kwargs,
    )


def create_token(client):
    token = client.post("/admin/api-tokens", json={"name": uuid.uuid4().hex}).json()
    return token["id"], {"Authorization": "Bearer " + token["token"]}


def wait(client, path, headers):
    deadline = time.monotonic() + 35
    while time.monotonic() < deadline:
        info = client.get(path, headers=headers).json()
        if info.get("finished_at"):
            return info
        time.sleep(0.05)
    pytest.fail(f"not finished: {info}")


class Objects:
    def __init__(self):
        self.data = {}
        self.uploads = []
        self.deletes = []
        self.fail = set()

    def put_object(self, **kw):
        self.data[kw["Key"]] = kw["Body"]
        self.uploads.append(kw["Body"])

    def get_object(self, **kw):
        data = self.data[kw["Key"]]
        return {"Body": io.BytesIO(data), "ContentLength": len(data)}

    def delete_objects(self, **kw):
        keys = [item["Key"] for item in kw["Delete"]["Objects"]]
        self.deletes.append(keys)
        for key in keys:
            if key not in self.fail:
                self.data.pop(key, None)
        return {"Errors": [{"Key": key} for key in keys if key in self.fail]}


def storage(cfg, client):
    from pyscripts.storage import S3ArtifactStore

    return S3ArtifactStore(
        cfg.model_copy(update={"object_store_bucket": "private"}), client
    )


def enable_storage(app, client=None):
    objects = client or Objects()
    app.state.tasks.payloads.store = storage(app.state.settings, objects)
    return objects


def test_rest_idempotency_retention_and_recovery(tmp_path):
    app = create_app(settings(tmp_path))
    key = str(uuid.uuid4())
    url = "/v1/tasks/" + key
    body = {"service": "jobs", "endpoint": "add", "params": {"value": 5}}
    with TestClient(app) as client:
        login_admin(client)
        service = register(client, tmp_path, "jobs", SOURCE)
        token, auth = create_token(client)
        _, other = create_token(client)
        objects = enable_storage(app)
        assert client.get(url).status_code == 401
        assert client.get(url, headers=auth).status_code == 404
        assert client.put(url, content='{"a":0,"a":0}', headers=auth).status_code == 422
        assert (
            client.put(url, json={**body, "params": {}}, headers=auth).status_code
            == 422
        )
        calls = []
        release = asyncio.Event()

        class Scheduler:
            async def execute(self, target, request_id, params):
                calls.append(request_id)
                await release.wait()
                return ExecutionOutcome(
                    True,
                    7,
                    logs=(CapturedLogChunk(0, "STDOUT", "text"),),
                    log_bytes=4,
                    service_calls=[{"id": "nested", "logs": ["secret"]}],
                )

        app.state.profile_scheduler = Scheduler()
        first = client.put(url, headers=auth, json=body)
        assert first.status_code == 201, first.text
        assert first.headers["location"] == url
        assert first.json()["status"] == "RUNNING"
        assert first.json()["started_at"] is not None
        assert first.json()["task_id"] == key
        assert client.get(url + "/result", headers=auth).status_code == 202
        assert client.put(url, headers=other, json=body).status_code == 404
        assert client.get(url, headers=other).status_code == 404
        assert (
            client.put(
                url, headers=auth, json={**body, "params": {"value": 9}}
            ).status_code
            == 409
        )
        assert client.put(url, headers=auth, json=body).json() == first.json()
        assert client.post(f"/admin/services/{service}/stop").is_success
        assert client.delete(f"/admin/services/{service}").status_code == 409

        dispatcher = app.state.task_dispatcher
        assert not objects.uploads
        client.portal.call(release.set)
        assert wait(client, url, auth)["status"] == "SUCCEEDED"

        async def check():
            async with app.state.session_factory() as session:
                assert (
                    await session.scalar(
                        select(func.count()).select_from(InvocationLog)
                    )
                    == 0
                )
                assert (
                    await session.scalar(
                        select(func.count())
                        .select_from(TaskPayload)
                        .where(TaskPayload.kind == "INPUT")
                    )
                    == 0
                )
                assert await session.scalar(
                    select(InvocationExecution.service_calls)
                ) == [{"id": "nested"}]

        client.portal.call(check)
        assert calls == [uuid.UUID(key)]
        result = client.get(url + "/result", headers=auth)
        assert (
            result.json()["result"] == 7
            and result.json()["logs"][0]["content"] == "text"
        )
        assert result.content == client.get(url + "/result", headers=auth).content
        assert client.put(url, headers=auth, json=body).json()["status"] == "SUCCEEDED"
        assert client.get(url + "/result", headers=other).status_code == 404
        assert client.get("/admin/invocations").json()[0]["id"] == key

        async def expire():
            async with session_scope(app.state.session_factory) as session:
                await session.execute(
                    update(TaskRequest).values(
                        result_expires_at=datetime.now(UTC) - timedelta(minutes=1),
                        cleanup_at=datetime.now(UTC) - timedelta(minutes=1),
                    )
                )
            await dispatcher.cleanup()

        client.portal.call(expire)
        assert client.get(url + "/result", headers=auth).status_code == 410
        assert not client.get(url, headers=auth).json()["available_formats"]
        assert client.delete(f"/admin/services/{service}").is_success
        assert client.get(url, headers=auth).json()["error_code"] == "TASK_DELETED"
        assert client.put(url, headers=auth, json=body).status_code == 410
        assert client.delete(f"/admin/api-tokens/{token}").is_success
        assert client.get(url, headers=auth).status_code == 401


def test_post_dispatch_crash_is_not_retried(tmp_path):
    app = create_app(settings(tmp_path))
    with TestClient(app) as client:
        login_admin(client)
        service = register(client, tmp_path, "jobs", SOURCE)
        _, auth = create_token(client)
        url = "/v1/tasks/" + str(uuid.uuid4())
        body = {"service": "jobs", "endpoint": "check", "params": {"value": 8}}
        objects = enable_storage(app)
        release = asyncio.Event()
        called = []

        class Scheduler:
            async def execute(self, target, key, data):
                called.append(key)
                await release.wait()
                return 5

        app.state.profile_scheduler = Scheduler()
        assert client.put(url, headers=auth, json=body).status_code == 201

        async def crash():
            d = app.state.task_dispatcher
            async with session_scope(app.state.session_factory) as session:
                row = await session.scalar(select(TaskRequest))
                writer = row.dispatch_id
                row.check_after = datetime.now(UTC) - timedelta(minutes=1)
            await d.recover()
            assert not await d.finish(row.task_id, writer, "FAILED", "OLD_WRITER")
            release.set()
            await asyncio.gather(*(job for job, _ in d.running.values()))

        client.portal.call(crash)
        assert len(called) == 1
    with TestClient(create_app(settings(tmp_path))) as client:
        login_admin(client)
        app = client.app
        enable_storage(app, objects)
        app.state.profile_scheduler = Scheduler()
        assert len(called) == 1
        assert (
            client.put(url, headers=auth, json=body).json()["error_code"]
            == "OUTCOME_UNKNOWN"
        )
        assert (
            client.get(url + "/result", headers=auth).json()["error_code"]
            == "OUTCOME_UNKNOWN"
        )
        assert client.post(f"/admin/services/{service}/stop").is_success
        assert client.delete(f"/admin/services/{service}").status_code == 409
        assert client.get("/admin/invocations").json()[0]["needs_reconciliation"]
        assert (
            client.post(f"/admin/tasks/{url.split('/')[-1]}/reconcile").status_code
            == 204
        )
        assert not client.get("/admin/invocations").json()[0]["needs_reconciliation"]
        assert client.delete(f"/admin/services/{service}").status_code == 204


def test_task_api_ray_and_generated_stubs(tmp_path, monkeypatch):
    namespace = uuid.uuid4().hex
    app = create_app(
        settings(tmp_path, ray_namespace=namespace, actor_max_per_profile=1)
    )
    ray.init(num_cpus=4, namespace=namespace, include_dashboard=False)
    try:
        with TestClient(app) as client:
            login_admin(client)
            service = register(client, tmp_path, "jobs", SOURCE)
            _, headers = create_token(client)
            objects = enable_storage(app)
            catalog = client.get("/v1/catalog").json()[0]
            download = client.get(catalog["task_proto_bundle_url"])
            assert download.status_code == 200, download.text
            assert (
                download.content == client.get(catalog["task_proto_bundle_url"]).content
            )
            root = tmp_path / "proto"
            with zipfile.ZipFile(io.BytesIO(download.content)) as z:
                z.extractall(root)
            subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "grpc_tools.protoc",
                    "-I.",
                    "--python_out=.",
                    "--grpc_python_out=.",
                    *[str(p.relative_to(root)) for p in root.rglob("*.proto")],
                ],
                cwd=root,
                check=True,
            )
            monkeypatch.syspath_prepend(str(root))
            from importlib import import_module

            sdk = f"pyscripts_jobs_s{uuid.UUID(service).hex}_sdk_proto.v1"
            types = import_module(sdk + ".service_pb2")
            jobs = import_module(sdk + ".task_api_pb2_grpc")
            tasks = import_module("pyscripts_tasks.v1.tasks_pb2")
            control = import_module("pyscripts_tasks.v1.tasks_pb2_grpc")
            auth = (("authorization", headers["Authorization"]),)
            with grpc.insecure_channel(
                f"127.0.0.1:{app.state.grpc_gateway.bound_port}"
            ) as channel:
                stub = jobs.JobsTasksStub(channel)
                status = control.TaskServiceStub(channel)
                for name in ("Add", "Check"):
                    submit = getattr(stub, "Submit" + name)
                    result = getattr(stub, "Get" + name + "Result")
                    for protocol in ("grpc", "rest"):
                        for value in (2, -1):
                            key = str(uuid.uuid4())
                            url = "/v1/tasks/" + key
                            ref = tasks.TaskRef(task_id=key)
                            meta = auth + (("pyscripts-task-id", key),)
                            request = getattr(types, name + "Request")(value=value)
                            body = {
                                "service": "jobs",
                                "endpoint": name.lower(),
                                "params": {"value": value},
                            }
                            if protocol == "grpc":
                                assert (
                                    submit(request, metadata=meta, timeout=5).task_id
                                    == key
                                )
                                assert (
                                    submit(request, metadata=meta, timeout=5).task_id
                                    == key
                                )
                                assert (
                                    client.put(
                                        url, headers=headers, json=body
                                    ).status_code
                                    == 409
                                )
                            else:
                                assert (
                                    client.put(
                                        url, headers=headers, json=body
                                    ).status_code
                                    == 201
                                )
                            info = wait(client, url, headers)
                            assert info["status"] == (
                                "SUCCEEDED" if value > 0 else "FAILED"
                            ), info
                            assert set(info["available_formats"]) == {"REST", "GRPC"}, (
                                info
                            )
                            assert (
                                status.GetTaskStatus(
                                    ref, metadata=auth, timeout=5
                                ).task_id
                                == key
                            )
                            grpc_response = result(ref, metadata=auth, timeout=5)
                            assert grpc_response.execution.request_id == key
                            assert (
                                grpc_response.execution.logs[0].content
                                == "hidden stdout\n"
                            )
                            scoped = f"/v1/services/jobs/{name.lower()}/{key}"
                            assert info["result_url"] == scoped + "/result"
                            retry = client.put(scoped, headers=headers, json=body["params"])
                            assert retry.status_code == (409 if protocol == "grpc" else 200)
                            rest = client.get(url + "/result", headers=headers).json()
                            assert client.get(info["result_url"], headers=headers).json() == {
                                k: v for k, v in rest.items() if k != "endpoint"
                            }
                            assert rest["logs"] and rest["task_id"] == key
                            if value < 0:
                                assert "ValueError" in rest["error_detail"]
                                assert (
                                    "ValueError"
                                    in grpc_response.execution.logs[-1].content
                                )
                            if value > 0:
                                assert rest["result"] == grpc_response.result == 4
                            else:
                                assert (
                                    rest["error"]
                                    == grpc_response.execution.error
                                    == "ValueError: negative"
                                )
                assert len(client.get("/admin/invocations").json()) == 8
                with pytest.raises(grpc.RpcError) as missing:
                    submit(request, metadata=auth)
                assert missing.value.code() == grpc.StatusCode.INVALID_ARGUMENT
                with pytest.raises(grpc.RpcError) as duplicate:
                    submit(request, metadata=meta + (("pyscripts-task-id", key),))
                assert duplicate.value.code() == grpc.StatusCode.INVALID_ARGUMENT
                with pytest.raises(grpc.RpcError) as mismatch:
                    stub.GetAddResult(ref, metadata=auth)
                assert mismatch.value.code() == grpc.StatusCode.FAILED_PRECONDITION
                assert (
                    dict(mismatch.value.trailing_metadata())["pyscripts-error-code"]
                    == "RESULT_FORMAT_MISMATCH"
                )

                invalid_key = str(uuid.uuid4())
                with pytest.raises(grpc.RpcError) as bad:
                    channel.unary_unary(catalog["endpoints"][0]["grpc_submit_method"])(
                        b"\x80", metadata=auth + (("pyscripts-task-id", invalid_key),)
                    )
                assert bad.value.code() == grpc.StatusCode.INVALID_ARGUMENT
                assert (
                    client.get("/v1/tasks/" + invalid_key, headers=headers).status_code
                    == 404
                )
                sync = import_module(sdk + ".service_pb2_grpc").JobsServiceStub(channel)
                assert sync.Add(types.AddRequest(value=1), metadata=auth).execution.logs
                failure = sync.Add(types.AddRequest(value=-1), metadata=auth)
                assert failure.execution.logs[0].content == "hidden stdout\n"
                fault_id = str(uuid.uuid4())
                fault_meta = auth + (("pyscripts-task-id", fault_id),)
                fault_ref = tasks.TaskRef(task_id=fault_id)
                stub.SubmitAdd(types.AddRequest(value=-1), metadata=fault_meta)
                assert (
                    wait(client, "/v1/tasks/" + fault_id, headers)["status"] == "FAILED"
                )
                assert (
                    stub.GetAddResult(fault_ref, metadata=auth)
                    .execution.logs[0]
                    .content
                    == "hidden stdout\n"
                )
                assert client.get(
                    "/v1/tasks/" + fault_id + "/result", headers=headers
                ).json()["logs"]
                assert client.post(f"/admin/services/{service}/stop").is_success
                assert result(ref, metadata=auth).execution.request_id == key
    finally:
        ray.shutdown()

    restored = create_app(settings(tmp_path))
    with (
        TestClient(restored),
        grpc.insecure_channel(
            f"127.0.0.1:{restored.state.grpc_gateway.bound_port}"
        ) as channel,
    ):
        enable_storage(restored, objects)
        old = jobs.JobsTasksStub(channel)
        assert old.GetCheckResult(ref, metadata=auth).execution.request_id == key
        assert (
            old.SubmitAdd(types.AddRequest(value=-1), metadata=fault_meta).task_id
            == fault_id
        )
        with pytest.raises(grpc.RpcError) as conflict:
            old.SubmitAdd(types.AddRequest(value=9), metadata=fault_meta)
        assert conflict.value.code() == grpc.StatusCode.ALREADY_EXISTS
        with pytest.raises(grpc.RpcError) as inactive:
            old.SubmitAdd(
                types.AddRequest(value=-1),
                metadata=auth + (("pyscripts-task-id", str(uuid.uuid4())),),
            )
        assert inactive.value.code() == grpc.StatusCode.NOT_FOUND


@pytest.mark.skipif(
    not os.environ.get("PYSCRIPTS_TEST_POSTGRES_URL"),
    reason="needs isolated PostgreSQL",
)
async def test_postgres_one_registration_and_one_dispatch():
    settings = Settings(
        database_url=SecretStr(os.environ["PYSCRIPTS_TEST_POSTGRES_URL"])
    )
    engine = create_engine(settings)
    factory = create_session_factory(engine)
    await create_schema(engine)
    await create_schema(engine)
    key, owner = uuid.uuid4(), uuid.uuid4()
    name = "jobs-" + key.hex
    async with session_scope(factory) as session:
        repo = PlatformRepository(session)
        service = await repo.create_service(
            CreateServiceRequest(name=name, git_url="https://example.invalid/jobs.git")
        )
        rev = await repo.create_revision(
            service.id,
            ResolvedRevisionRequest(
                revision=key.hex,
                artifact_uri="file:///tmp/v1.zip",
                artifact_digest="a" * 64,
                runtime_profile="test",
                requires_python=">=3.12",
                dependencies=[],
                endpoints=[
                    {
                        "id": "add",
                        "task_type": "compute",
                        "entrypoint": "service:add",
                        "response_schema": {"type": "Int64"},
                    }
                ],
            ),
        )
        await repo.activate_revision(service.id, rev.id)
    objects = Objects()
    calls = []
    release = asyncio.Event()

    class Scheduler:
        async def execute(self, target, task_id, data):
            calls.append(task_id)
            await release.wait()
            return 42

    apis = [
        TaskService(factory, settings, storage(settings, objects)) for _ in range(2)
    ]
    workers = [TaskDispatcher(api, Scheduler) for api in apis]
    api = apis[0]

    async def drain(*dispatchers):
        await asyncio.gather(
            *(job for d in dispatchers for job, _ in d.running.values())
        )

    try:
        submitted = await asyncio.gather(
            *(apis[i % 2].submit(owner, key, name, "add", b"{}") for i in range(100))
        )
        assert sum(created for _, created in submitted) == 1
        release.set()
        await drain(*workers)
        assert calls == [key]
        assert (await api.get_status(owner, key)).status.value == "SUCCEEDED"
        # Pre-task gateways delete terminal invocations directly, regardless
        # of whether the task's result is still being served.
        from sqlalchemy import delete

        from pyscripts.models import Invocation

        async with session_scope(factory) as session:
            await session.execute(delete(Invocation).where(Invocation.id == key))
        assert (await api.get_status(owner, key)).status.value == "SUCCEEDED"
        limited = TaskService(
            factory,
            settings.model_copy(update={"task_concurrency": 3}),
            storage(settings, objects),
        )
        dispatcher = TaskDispatcher(limited, Scheduler)
        release.clear()
        replies = await asyncio.gather(
            *(
                limited.submit(owner, uuid.uuid4(), name, "add", b"{}")
                for _ in range(20)
            ),
            return_exceptions=True,
        )
        assert sum(isinstance(r, TaskError) and r.status == 429 for r in replies) == 17
        assert len(dispatcher.running) == 3
        release.set()
        await drain(dispatcher)
        assert len(calls) == 4
    finally:
        await engine.dispose()


def test_inflight_config_and_result_are_pinned(tmp_path):
    from test_service_config import artifact, local_runtime, save

    app = create_app(settings(tmp_path))
    with TestClient(app) as client:
        login_admin(client)
        service = client.post(
            "/admin/services",
            json={
                "name": "config-test",
                "git_url": "https://example.invalid/config.git",
            },
        ).json()["id"]
        url = f"/admin/services/{service}"
        assert client.post(
            url + "/revisions/import", json=artifact(tmp_path)
        ).is_success

        def activate(count):
            form = client.get(url + "/config").json()
            assert client.post(
                url + "/config/versions", json=save(form, count=count, suffix="secret")
            ).is_success

        activate(20)
        enable_storage(app)
        _, calls, auth = local_runtime(client, tmp_path)
        release = asyncio.Event()
        run = app.state.profile_scheduler.execute

        async def pause(*args):
            await release.wait()
            return await run(*args)

        app.state.profile_scheduler.execute = pause
        task = "/v1/tasks/" + str(uuid.uuid4())
        body = {"service": "config-test", "endpoint": "run", "params": {"value": 4}}
        response = client.put(task, headers=auth, json=body)
        assert response.status_code == 201 and "secret" not in response.text
        activate(50)
        policy = url + "/endpoints/run/invocation-policy"
        assert client.patch(policy, json={"retention_count": 1}).is_success
        assert client.put(task, headers=auth, json=body).status_code == 200
        dispatcher = app.state.task_dispatcher
        client.portal.call(release.set)
        wait(client, task, auth)
        assert len(calls) == 1
        assert client.get(task + "/result", headers=auth).json()["result"] == 24
        assert client.get("/admin/invocations").json()[0]["config_version"] == 1
        client.portal.call(dispatcher.cleanup)
        assert client.get(task + "/result", headers=auth).json()["result"] == 24


def test_result_logs_and_sync_id_compatibility(tmp_path):
    app = create_app(settings(tmp_path))

    class Scheduler:
        async def execute(self, target, request_id, params):
            return ExecutionOutcome(
                params["value"] > 0,
                42,
                logs=(CapturedLogChunk(0, "STDOUT", "text"),),
                log_bytes=4,
                error_type="ValueError",
                error_message="summary\nprivate trace",
                traceback="internal",
                service_calls=[{"id": "child", "logs": ["internal"]}],
            )

    with TestClient(app) as client:
        login_admin(client)
        service = register(client, tmp_path, "jobs", SOURCE)
        _, auth = create_token(client)
        app.state.profile_scheduler = Scheduler()
        policy = f"/admin/services/{service}/endpoints/add/invocation-policy"
        assert client.patch(policy, json={"log_mode": "INVALID"}).status_code == 422
        for value in (1, -1):
            result = client.post(
                "/v1/services/jobs/add", headers=auth, json={"value": value}
            ).json()
            key = result["request_id"]
            assert key == result["task_id"]
            assert client.get("/v1/tasks/" + key, headers=auth).status_code == 404
            assert result["logs"][0]["content"] == "text"
            if value < 0:
                assert result["error"] == "ValueError: summary"
                assert result["error_detail"] == "internal"
            assert client.get(f"/admin/invocations/{key}/logs").json() == []
            assert "logs" not in client.get(f"/admin/invocations/{key}/calls").json()[0]


async def test_private_object_journal_and_checksum(tmp_path):
    from pyscripts.models import TaskObject
    from pyscripts.storage import S3ArtifactStore
    from pyscripts.tasks.payloads import PayloadStore, PayloadUnavailable, discard

    class Objects:
        def __init__(self):
            self.data = {}

        def put_object(self, **kwargs):
            self.data[kwargs["Key"]] = kwargs["Body"]

        def get_object(self, **kwargs):
            return {"Body": io.BytesIO(self.data[kwargs["Key"]])}

        def delete_object(self, **kwargs):
            self.data.pop(kwargs["Key"], None)

    config = settings(tmp_path, object_store_bucket="private")
    engine = create_engine(config)
    await create_schema(engine)
    factory = create_session_factory(engine)
    client = Objects()
    storage = PayloadStore(factory, S3ArtifactStore(config, client), config)
    key = uuid.uuid4()
    data = b"sensitive" * 500
    try:
        attached = await storage.prepare(key, "REST", data)
        orphan = await storage.prepare(key, "REST", data)
        async with session_scope(factory) as session:
            session.add(
                TaskRequest(
                    task_id=key,
                    owner_token_id=uuid.uuid4(),
                    request_digest="a" * 64,
                )
            )
            await session.flush()
            await storage.attach(session, attached)
            await session.execute(
                update(TaskObject)
                .where(TaskObject.key == orphan.object_key)
                .values(collect_after=datetime.now(UTC) - timedelta(minutes=1))
            )
        await storage.collect()
        assert list(client.data) == [attached.object_key]
        assert await storage.read(attached) == data
        client.data[attached.object_key] = b"broken"
        with pytest.raises(PayloadUnavailable):
            await storage.read(attached)
        async with session_scope(factory) as session:
            await discard(session, TaskPayload.task_id == key)
        await storage.collect()
        assert not client.data
    finally:
        await engine.dispose()


@pytest.mark.parametrize("use_endpoint_path", [False, True])
async def test_lost_registration_replies_on_real_sockets(tmp_path, monkeypatch, use_endpoint_path):
    """Disconnect after the commit but before either transport can reply."""
    import json
    import socket

    import httpx
    import uvicorn

    from pyscripts.runtime.loader import TaskResult

    config = settings(tmp_path)

    def seed():
        with TestClient(create_app(config)) as client:
            login_admin(client)
            register(client, tmp_path, "jobs", SOURCE)
            return create_token(client)[1], client.get("/v1/catalog").json()[0]

    auth, catalog = await asyncio.to_thread(seed)
    app = create_app(config)
    committed = asyncio.Event()
    resume = asyncio.Event()
    called = []
    original = TaskService.submit

    async def lose_reply(*args, **kwargs):
        status, created = await original(*args, **kwargs)
        if created:
            committed.set()
            await resume.wait()
        return status, created

    monkeypatch.setattr(TaskService, "submit", lose_reply)

    class Counter:
        async def execute(self, target, request_id, params):
            called.append(str(request_id))
            await asyncio.sleep(0.1)
            return 5

        async def execute_grpc(self, target, request_id, payload):
            called.append(str(request_id))
            await asyncio.sleep(0.1)
            return ExecutionOutcome(True, TaskResult({"GRPC": b"\x08\x05"}, {}))

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(app, log_level="error", ws="none"))
        serving = asyncio.create_task(server.serve(sockets=[sock]))
        try:
            async with asyncio.timeout(10):
                while not server.started:
                    if serving.done():
                        await serving
                    await asyncio.sleep(0.02)
            app.state.profile_scheduler = Counter()
            enable_storage(app)
            key = str(uuid.uuid4())
            path = ("/v1/services/jobs/add/" if use_endpoint_path else "/v1/tasks/") + key
            params = {"value": 3}
            wrapped = {"service": "jobs", "endpoint": "add", "params": params}
            body = json.dumps(params if use_endpoint_path else wrapped)
            _, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(
                (
                    f"PUT {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: {auth['Authorization']}\r\n"
                    f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n\r\n{body}"
                ).encode()
            )
            await writer.drain()
            await asyncio.wait_for(committed.wait(), 5)
            writer.close()
            await writer.wait_closed()
            committed.clear()
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}", headers=auth
            ) as client:
                assert (await client.get("/v1/tasks/" + key)).json()["task_id"] == key
                assert (await client.put(path, content=body)).status_code == 200
                assert (await client.put("/v1/tasks/" + key, json=wrapped)).status_code == 200
                grpc_id = str(uuid.uuid4())
                async with grpc.aio.insecure_channel(
                    f"127.0.0.1:{app.state.grpc_gateway.bound_port}"
                ) as channel:
                    rpc = catalog["endpoints"][0]["grpc_submit_method"]
                    submit = channel.unary_unary(rpc)
                    metadata = (
                        ("authorization", auth["Authorization"]),
                        ("pyscripts-task-id", grpc_id),
                    )
                    with pytest.raises(grpc.aio.AioRpcError) as error:
                        await submit(b"", metadata=metadata, timeout=1)
                    assert error.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED
                    assert committed.is_set()
                    await submit(b"", metadata=metadata, timeout=2)
                resume.set()
                for task_id in (key, grpc_id):
                    async with asyncio.timeout(5):
                        while True:
                            info = (await client.get("/v1/tasks/" + task_id)).json()
                            if info["finished_at"]:
                                assert info["status"] == "SUCCEEDED"
                                break
                            await asyncio.sleep(0.05)
                assert sorted(called) == sorted([key, grpc_id])
        finally:
            resume.set()
            server.should_exit = True
            await serving


def test_concurrency_timeout_and_storage_retry(tmp_path, monkeypatch):
    from pyscripts.tasks.payloads import PayloadUnavailable

    config = settings(
        tmp_path,
        task_concurrency=1,
        invocation_timeout_seconds=0.05,
    )
    app = create_app(config)
    calls = []

    class Scheduler:
        async def execute(self, target, request_id, params):
            calls.append(params["value"])
            if params["value"] == 2:
                await asyncio.sleep(1)
            return params["value"]

    with TestClient(app) as client:
        login_admin(client)
        register(client, tmp_path, "jobs", SOURCE)
        _, auth = create_token(client)
        app.state.profile_scheduler = Scheduler()
        d = app.state.task_dispatcher
        enable_storage(app)

        def submit(index, key):
            return client.put(
                "/v1/tasks/" + key,
                headers=auth,
                json={"service": "jobs", "endpoint": "add", "params": {"value": index}},
            )

        keys = [str(uuid.uuid4()) for _ in range(3)]
        original = d.api.payloads.prepare
        storage_calls = []

        async def fail_first_write(key, kind, payload):
            if kind == "REST":
                storage_calls.append(key)
                if len(storage_calls) == 1:
                    raise PayloadUnavailable
            return await original(key, kind, payload)

        monkeypatch.setattr(d.api.payloads, "prepare", fail_first_write)
        assert submit(1, keys[0]).status_code == 201
        assert submit(1, keys[0]).status_code == 200
        assert submit(2, keys[1]).status_code == 429
        assert client.get("/v1/tasks/" + keys[1], headers=auth).status_code == 404
        assert wait(client, "/v1/tasks/" + keys[0], auth)["status"] == "SUCCEEDED"
        assert len(storage_calls) == 2 and calls == [1]
        assert submit(2, keys[1]).status_code == 201
        assert (
            wait(client, "/v1/tasks/" + keys[1], auth)["error_code"]
            == "EXECUTION_TIMEOUT"
        )
        assert calls == [1, 2]
