from __future__ import annotations

import hashlib
import zipfile
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from oidc_provider import login_admin
from pydantic import SecretStr

from pyscripts.api import create_app
from pyscripts.config import Settings
from pyscripts.interface_metadata import (
    InterfaceMetadataError,
    parse_artifact_interface,
)
from pyscripts.runtime.loader import EndpointDefinition, VersionedRuntime

FIELDS = '    suffix: str = "TEST_ONLY"\n    count: int = 7\n'


def artifact(
    root: Path,
    revision="r1",
    fields=FIELDS,
    extra="",
    dependency="pyscripts-hook>=0.2",
    compute=False,
    runtime="local",
):
    path = root / f"{revision}.zip"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(
            "pyproject.toml",
            f"""
[project]
name = "example"
version = "0.1"
requires-python = ">=3.12"
dependencies = ["{dependency}"]
[tool.pyscript]
spec_version = 2
runtime = "{runtime}"
modules = ["service", "my_settings"]
""",
        )
        archive.writestr(
            "my_settings.py",
            (
                "from sc_hook import config\n@config\nclass Settings:\n"
                + fields
                + "\nsettings = Settings()\n"
                if fields
                else "settings = None\n"
            )
            + extra,
        )
        archive.writestr(
            "service.py",
            "from sc_hook import hook, Int64, IOType\n"
            "from my_settings import settings\n"
            "@hook(io_types=[IOType.Rest, IOType.Grpc])\n"
            + ("" if compute else "async ")
            + "def run(value: Int64) -> Int64:\n"
            "    return value + (settings.count if settings else 0)\n",
        )
    return {
        "revision": revision,
        "artifact_uri": path.as_uri(),
        "artifact_digest": hashlib.sha256(path.read_bytes()).hexdigest(),
    }


def test_discovery_guards(tmp_path):
    for kwargs, message in [
        ({"extra": "early = settings.count"}, "unbound"),
        ({"extra": "@config\nclass Another:\n    x: int"}, "multiple config classes"),
        ({"dependency": "pyscripts-hook>=99"}, "does not satisfy"),
        ({}, None),
    ]:
        data = artifact(tmp_path, **kwargs)
        args = data["artifact_uri"], data["artifact_digest"]
        if message:
            with pytest.raises(InterfaceMetadataError, match=message):
                parse_artifact_interface(*args)
        else:
            spec = parse_artifact_interface(*args)
            assert spec.config_class == "my_settings:Settings"
            assert "TEST_ONLY" not in spec.model_dump_json()


@pytest.fixture
def console(tmp_path):
    app = create_app(
        Settings(
            database_url=SecretStr(f"sqlite+aiosqlite:///{tmp_path / 'config.db'}"),
            grpc_enabled=False,
            ray_use_label_selector=False,
            require_registered_runtime_profiles=False,
        )
    )
    with TestClient(app) as client:
        login_admin(client)
        service = client.post(
            "/admin/services",
            json={
                "name": "config-test",
                "git_url": "https://example.invalid/config.git",
            },
        ).json()
        yield client, "/admin/services/" + service["id"]


def expected(form):
    return {
        f"expected_{name}": form[name]
        for name in ("active_revision_id", "active_config_version_id", "release_id")
    }


def save(form, **values):
    return dict(
        **expected(form),
        values=values,
        target_revision_id=form["target_revision_id"],
        mode="APPLY" if form["revision_status"] == "ACTIVE" else "ACTIVATE_REVISION",
    )


def test_activation_execution_and_rollback(console, tmp_path):
    client, url = console

    def get():
        return client.get(url + "/config").json()

    def post(data):
        return client.post(url + "/config/versions", json=data)

    assert get()["target_revision_id"] is None
    result = client.post(url + "/revisions/import", json=artifact(tmp_path))
    assert result.status_code == 201, result.text
    r1 = result.json()
    assert (r1["status"], r1["config_status"]) == ("READY", "PENDING")
    assert client.post(url + "/revisions/" + r1["id"] + "/activate").status_code == 409
    form = get()
    assert not form["initial_values"] and "TEST_ONLY" not in str(form)
    for values in (
        {"count": 0},
        {"count": True, "suffix": "private"},
        {"count": 1.0, "suffix": ""},
        {"count": 0, "suffix": "", "other": 1},
    ):
        result = post(save(form, **values))
        assert result.status_code == 422 and "private" not in result.text
    duplicate = client.post(
        url + "/config/versions", content='{"values":{},"values":{}}'
    )
    assert duplicate.status_code == 422
    result = post(save(form, count=0, suffix=""))
    assert result.status_code == 201, result.text
    v1 = get()
    assert v1["active_config_version"] == 1
    assert client.get(url + "/config/versions").json()[0]["created_by"] == "alice"
    assert post(save(v1, count=0, suffix="")).status_code == 200
    assert post(save(form, count=1, suffix="")).status_code == 409
    token = client.post("/admin/api-tokens", json={"name": "app"}).json()["token"]
    headers = {"Authorization": "Bearer " + token}
    runtime = VersionedRuntime(tmp_path / "cache")
    calls = []

    class LocalScheduler:
        async def execute(self, target, request_id, params):
            calls.append(target)
            return await runtime.execute(
                target.service_name,
                target.revision,
                target.endpoint_id,
                {},
                params,
                artifact_uri=target.artifact_uri,
                artifact_digest=target.artifact_digest,
                endpoints=[
                    EndpointDefinition.from_manifest(m)
                    for m in target.endpoint_manifest
                ],
                config_snapshot=target.config_snapshot,
            )

    client.app.state.profile_scheduler = LocalScheduler()

    def invoke():
        result = client.post(
            "/v1/services/config-test/run", json={"value": 5}, headers=headers
        )
        assert result.is_success, result.text
        return result.json()["result"]

    assert invoke() == 5
    assert post(save(v1, count=-3, suffix="PRODUCTION")).status_code == 201
    assert invoke() == 2
    assert dict(calls[0].config_snapshot.entries)["count"] == 0
    assert "PRODUCTION" not in repr(calls[-1])
    v2 = get()
    history = client.get(url + "/config/versions")
    assert history.headers["cache-control"] == "no-store"
    assert "PRODUCTION" not in history.text and len(history.json()) == 2
    for endpoint in ("/v1/catalog", "/admin/invocations", url, url + "/revisions"):
        assert "PRODUCTION" not in client.get(endpoint).text
    assert client.get("/admin/invocations").json()[0]["config_version"] == 2
    restore = url + "/config/versions/" + v1["active_config_version_id"] + "/restore"
    assert client.post(restore, json=expected(v2)).status_code == 201
    assert get()["active_config_version"] == 3 and invoke() == 5
    r2 = client.post(
        url + "/revisions/import",
        json=artifact(tmp_path, "r2", FIELDS + "    new: int\n"),
    ).json()
    assert r2["missing_fields"] == ["new"] and invoke() == 5
    candidate = client.get(url + "/config", params={"revision_id": r2["id"]}).json()
    assert candidate["initial_values"] == {"count": 0, "suffix": ""}
    assert post(save(candidate, count=2, suffix="ok", new=3)).status_code == 201
    assert client.post(restore, json=expected(get())).status_code == 409
    assert invoke() == 7
    r3 = client.post(
        url + "/revisions/import", json=artifact(tmp_path, "r3", "")
    ).json()
    assert r3["config_status"] == "REMOVAL_PENDING" and invoke() == 7
    removal = save(client.get(url + "/config", params={"revision_id": r3["id"]}).json())
    assert post(removal).status_code == 409
    assert post(dict(**removal, confirm_removal=True)).is_success
    assert get()["active_config_version_id"] is None and invoke() == 5
    assert client.post(url + "/stop").is_success
    releases = client.get(url + "/releases").json()
    assert len(releases) == 5
    result = client.post(
        url + "/releases/" + v2["release_id"] + "/restore", json=expected(get())
    )
    assert result.is_success, result.text
    assert (
        get()["service_status"] == "STOPPED" and get()["active_revision_id"] == r1["id"]
    )
    assert get()["active_config_version_id"] == v2["active_config_version_id"]
    assert client.post(url + "/start").is_success and invoke() == 2
    assert client.post(url + "/stop").is_success
    assert client.delete(url).is_success
    client.cookies.clear()
    assert client.get(url + "/config", headers=headers).status_code == 401


@pytest.mark.parametrize("compute", [False, True])
def test_grpc_route_rebinds_only_for_same_revision(console, tmp_path, compute):
    import asyncio

    from pyscripts.grpc_gateway.server import GrpcInvocationDispatcher
    from pyscripts.runtime.compute import run_compute_task

    client, url = console
    state = client.app.state
    token = client.post("/admin/api-tokens", json={"name": "grpc"}).json()["token"]
    data = artifact(
        tmp_path, "grpc-compute-v1" if compute else "grpc-v1", compute=compute
    )
    assert client.post(url + "/revisions/import", json=data).is_success

    def apply(count):
        form = client.get(url + "/config").json()
        response = client.post(
            url + "/config/versions", json=save(form, count=count, suffix="")
        )
        assert response.is_success, response.text

    apply(1)
    route = next(iter(state.grpc_routes.snapshot().values()))
    target = route.target
    assert target.config_snapshot is None
    runtime = VersionedRuntime(tmp_path / "grpc")
    endpoints = [EndpointDefinition.from_manifest(m) for m in target.endpoint_manifest]
    loaded = client.portal.call(
        runtime.ensure_loaded,
        target.service_name,
        target.revision,
        target.artifact_uri,
        target.artifact_digest,
        endpoints,
    )
    codec = loaded.grpc_codecs["run"]
    payload = codec.request_type(value=8).SerializeToString()

    class Context:
        def invocation_metadata(self):
            return (("authorization", "Bearer " + token),)

        def set_trailing_metadata(self, metadata):
            assert ("pyscripts-status", "SUCCEEDED") in metadata

        async def abort(self, status, message):
            pytest.fail(message)

    class Scheduler:
        async def execute_grpc(self, bound, request_id, data):
            self.snapshot = bound.config_snapshot
            if compute:
                return await asyncio.to_thread(
                    run_compute_task,
                    transport="grpc",
                    cache_root=str(tmp_path / "compute"),
                    environment_digest="test",
                    service=bound.service_name,
                    revision=bound.revision,
                    endpoint_id=bound.endpoint_id,
                    context={},
                    payload=data,
                    artifact_uri=bound.artifact_uri,
                    artifact_digest=bound.artifact_digest,
                    endpoint_manifest=bound.endpoint_manifest,
                    config_snapshot=self.snapshot,
                )
            return await runtime.execute_grpc(
                bound.service_name,
                bound.revision,
                bound.endpoint_id,
                {},
                data,
                artifact_uri=bound.artifact_uri,
                artifact_digest=bound.artifact_digest,
                endpoints=endpoints,
                config_snapshot=self.snapshot,
            )

    scheduler = Scheduler()
    dispatch = GrpcInvocationDispatcher(state.session_factory, scheduler, 10)
    apply(2)
    output = client.portal.call(dispatch, route, payload, Context())
    assert codec.response_type.FromString(output).result == 10
    assert client.post(
        url + "/revisions/import", json=artifact(tmp_path, "grpc-v2")
    ).is_success
    apply(3)
    output = client.portal.call(dispatch, route, payload, Context())
    assert codec.response_type.FromString(output).result == 9
    assert client.get("/admin/invocations").json()[0]["config_version"] == 1


def test_schema_evolution_and_service_boundaries(console, tmp_path):
    client, url = console

    def publish(revision, fields):
        data = artifact(tmp_path, revision, fields)
        response = client.post(url + "/revisions/import", json=data)
        assert response.is_success, response.text
        return response.json()

    publish("initial", FIELDS)
    assert client.get("/admin/services").json()[0]["config_pending"]
    form = client.get(url + "/config").json()
    assert client.post(
        url + "/config/versions", json=save(form, count=77, suffix="abc")
    ).is_success
    current = client.get(url + "/config").json()
    assert publish("refactor", FIELDS.replace("7", "9"))["status"] == "ACTIVE"
    assert client.get(url + "/config").json()["active_config_version"] == 1
    assert publish("smaller", "    count: int\n")["status"] == "ACTIVE"
    smaller = client.get(url + "/config").json()
    assert smaller["initial_values"] == {"count": 77}
    assert smaller["active_config_version"] == 2
    assert not client.get("/admin/services").json()[0]["config_pending"]
    changed = publish("changed", "    count: str\n")
    form = client.get(url + "/config?revision_id=" + changed["id"]).json()
    assert form["initial_values"] == {}
    assert form["fields"][0]["change"] == "TYPE_CHANGED"
    assert form["config_status"] == "PENDING"
    other = client.post(
        "/admin/services",
        json={
            "name": "another-service",
            "git_url": "https://example.invalid/other.git",
        },
    ).json()
    other_url = "/admin/services/" + other["id"]
    assert (
        client.get(other_url + "/config?revision_id=" + changed["id"]).status_code
        == 404
    )
    assert (
        client.get(
            other_url + "/config/versions/" + current["active_config_version_id"]
        ).status_code
        == 404
    )
    assert (
        client.post(
            other_url + "/releases/" + current["release_id"] + "/restore",
            json=expected(current),
        ).status_code
        == 404
    )
    assert (
        client.post(
            url
            + "/config/versions/"
            + current["active_config_version_id"]
            + "/restore",
            json=expected(smaller),
        ).status_code
        == 409
    )
    assert client.get(url + "/config").json() == smaller


async def test_config_upgrade_is_repeatable(tmp_path):
    from sqlalchemy import inspect, select

    from pyscripts.db import (
        create_engine,
        create_schema,
        create_session_factory,
        session_scope,
    )
    from pyscripts.models import ServiceRelease
    from pyscripts.repository import PlatformRepository
    from pyscripts.schemas import CreateServiceRequest, ResolvedRevisionRequest

    engine = create_engine(
        Settings(
            database_url=SecretStr(f"sqlite+aiosqlite:///{tmp_path / 'migration.db'}")
        )
    )
    try:
        await create_schema(engine)
        factory = create_session_factory(engine)
        async with session_scope(factory) as session:
            repo = PlatformRepository(session)
            service = await repo.create_service(
                CreateServiceRequest(
                    name="no-config", git_url="https://example.invalid/test.git"
                )
            )
            revision = await repo.create_revision(
                service.id,
                ResolvedRevisionRequest(
                    revision="before-upgrade",
                    artifact_uri="file:///unused.zip",
                    artifact_digest="a" * 64,
                    runtime_profile="local",
                    requires_python=">=3.12",
                    endpoints=[
                        {"id": "run", "task_type": "io", "entrypoint": "service:run"}
                    ],
                ),
            )
            await repo.activate_revision(service.id, revision.id)
            await repo.stop_service(service.id)
        async with engine.begin() as connection:
            for table, column in (
                ("services", "active_config_version_id"),
                ("invocation_executions", "config_version_id"),
            ):
                # SQLite cannot drop a column referenced by a table-level foreign key.
                await connection.exec_driver_sql(
                    f"CREATE TABLE old_{table} AS SELECT * FROM {table}"
                )
                await connection.exec_driver_sql(
                    f"ALTER TABLE old_{table} DROP COLUMN {column}"
                )
                await connection.exec_driver_sql(f"DROP TABLE {table}")
                await connection.exec_driver_sql(
                    f"ALTER TABLE old_{table} RENAME TO {table}"
                )
            await connection.exec_driver_sql("DROP TABLE service_releases")
            await connection.exec_driver_sql("DROP TABLE service_config_versions")
        await create_schema(engine)
        await create_schema(engine)
        async with engine.connect() as connection:
            indexes = await connection.run_sync(
                lambda conn: inspect(conn).get_indexes("invocation_executions")
            )
            assert any(idx["column_names"] == ["config_version_id"] for idx in indexes)
        async with session_scope(factory) as session:
            release = (await session.scalars(select(ServiceRelease))).one()
            assert (
                release.revision_id == revision.id and release.config_version_id is None
            )
            assert release.source == "MIGRATION"
    finally:
        await engine.dispose()


def test_environment_release_can_be_restored_without_moving_shared_label(
    console, tmp_path
):
    from pyscripts.interface_metadata import LocalArtifactInterfaceInspector
    from pyscripts.runtime.profiles import RuntimeEnvironmentValidation

    client, url = console

    class RuntimeValidator:
        async def validate(self, **kwargs):
            return RuntimeEnvironmentValidation(
                resolved_dependencies={},
                validation_result={},
                runtime_env={},
                environment_digest=hashlib.sha256(
                    kwargs["profile_ref"].encode()
                ).hexdigest(),
            )

    client.app.state.runtime_profile_validator = RuntimeValidator()
    client.app.state.interface_inspector = LocalArtifactInterfaceInspector()
    v1 = client.post("/admin/runtime-labels", json={"name": "local"}).json()
    assert v1["status"] == "ACTIVE"
    first = artifact(tmp_path)
    assert client.post(url + "/revisions/import", json=first).is_success
    form = client.get(url + "/config").json()
    assert client.post(
        url + "/config/versions", json=save(form, count=1, suffix="old")
    ).is_success
    active = client.get(url + "/config").json()

    # A pinned revision keeps the existing runtime available during the switch.
    other = client.post(
        "/admin/services",
        json={
            "name": "keep-old",
            "git_url": "https://example.invalid/keep.git",
        },
    ).json()
    pinned = artifact(tmp_path, revision="pinned", fields="", runtime="local@v1")
    assert client.post(
        "/admin/services/" + other["id"] + "/revisions/import", json=pinned
    ).is_success
    v2 = client.post(
        "/admin/runtime-labels/" + v1["label_id"] + "/versions", json={}
    ).json()
    assert client.post(
        "/admin/runtime-profile-versions/" + v2["id"] + "/activate"
    ).is_success
    history = client.get(url + "/releases").json()
    assert [row["runtime_profile"] for row in history] == ["local@v2", "local@v1"]
    assert history[0]["source"] == "RUNTIME"
    assert (
        client.post(
            url + "/config/versions", json=save(active, count=2, suffix="old")
        ).status_code
        == 409
    )
    form = client.get(url + "/config").json()
    restored = client.post(
        url + "/releases/" + active["release_id"] + "/restore", json=expected(form)
    )
    assert restored.is_success, restored.text
    assert client.get(url).json()["active_revision"]["runtime_profile"] == "local@v1"
    assert (
        client.get("/admin/runtime-labels").json()[0]["active_version_id"] == v2["id"]
    )
