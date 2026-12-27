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
    second=False,
    lazy=False,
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
        if second:
            archive.writestr(
                "cache_settings.py",
                "from sc_hook import config\n@config\nclass Settings:\n"
                "    count: int = 900\ncache = Settings()\n",
            )
        archive.writestr(
            "service.py",
            "from sc_hook import hook, Int64, IOType\n"
            "from my_settings import settings\n"
            + ("from cache_settings import cache\n" if second and not lazy else "")
            + "@hook(io_types=[IOType.Rest, IOType.Grpc])\n"
            + ("" if compute else "async ")
            + "def run(value: Int64) -> Int64:\n"
            + ("    from cache_settings import cache\n" if second and lazy else "")
            + "    return value + (settings.count if settings else 0)"
            + (" + cache.count" if second else "")
            + "\n",
        )
    return {
        "revision": revision,
        "artifact_uri": path.as_uri(),
        "artifact_digest": hashlib.sha256(path.read_bytes()).hexdigest(),
    }


def test_discovery_guards(tmp_path):
    for kwargs, message in [
        ({"extra": "early = settings.count"}, "unbound"),
        ({"extra": "@config\nclass Settings:\n    x: int"}, "duplicate config class"),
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


def local_runtime(client, tmp_path):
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
                version_ids=(str(target.service_id), str(target.revision_id)),
            )

    client.app.state.profile_scheduler = LocalScheduler()

    def invoke():
        result = client.post(
            "/v1/services/config-test/run", json={"value": 5}, headers=headers
        )
        assert result.is_success, result.text
        return result.json()["result"]

    return invoke, calls, headers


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
    invoke, calls, headers = local_runtime(client, tmp_path)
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
@pytest.mark.parametrize("second", [False, True])
def test_grpc_route_rebinds_only_for_same_revision(console, tmp_path, compute, second):
    import asyncio

    from pyscripts.grpc_gateway.server import GrpcInvocationDispatcher
    from pyscripts.runtime.compute import run_compute_task

    client, url = console
    state = client.app.state
    token = client.post("/admin/api-tokens", json={"name": "grpc"}).json()["token"]
    data = artifact(
        tmp_path,
        "grpc-compute-v1" if compute else "grpc-v1",
        compute=compute,
        second=second,
    )
    assert client.post(url + "/revisions/import", json=data).is_success

    def apply(count):
        form = client.get(url + "/config").json()
        values = {"count": count, "suffix": ""}
        if second:
            values = {
                "my_settings:Settings.count": count,
                "my_settings:Settings.suffix": "",
                "cache_settings:Settings.count": count * 10,
            }
        response = client.post(url + "/config/versions", json=save(form, **values))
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
    assert codec.response_type.FromString(output).result == (30 if second else 10)
    assert client.post(
        url + "/revisions/import", json=artifact(tmp_path, "grpc-v2", second=second)
    ).is_success
    apply(3)
    output = client.portal.call(dispatch, route, payload, Context())
    assert codec.response_type.FromString(output).result == (19 if second else 9)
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


@pytest.fixture
def registered_profile(console):
    from pyscripts.interface_metadata import LocalArtifactInterfaceInspector
    from pyscripts.runtime.profiles import RuntimeEnvironmentValidation

    client, _ = console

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
    return v1


def test_environment_release_can_be_restored_without_moving_shared_label(
    console, tmp_path, registered_profile
):
    client, url = console
    v1 = registered_profile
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


def test_single_to_multiple_configs_and_back(console, tmp_path):
    client, url = console
    key = "my_settings:Settings.count"
    text_key = "my_settings:Settings.suffix"
    other = "cache_settings:Settings.count"

    def publish(name, **kwargs):
        result = client.post(
            url + "/revisions/import", json=artifact(tmp_path, name, **kwargs)
        )
        assert result.status_code == 201, result.text
        return result.json()

    def form(revision=None):
        params = {"revision_id": revision["id"]} if revision else {}
        return client.get(url + "/config", params=params).json()

    def submit(f, values, status=201):
        result = client.post(url + "/config/versions", json=save(f, **values))
        assert result.status_code == status, result.text
        return result.json()

    def restore_release(release):
        result = client.post(
            url + "/releases/" + release["release_id"] + "/restore",
            json=dict(expected(form()), confirm_removal=True),
        )
        assert result.is_success, result.text

    old = publish("legacy")
    legacy = submit(form(), {"count": 0, "suffix": "legacy-value"})
    multi = publish("two", second=True)
    assert multi["status"] == "READY" and multi["missing_fields"] == [other]
    assert form()["target_revision_id"] == old["id"]
    draft = form(multi)
    assert draft["initial_values"] == {key: 0, text_key: "legacy-value"}
    assert draft["removed_fields"] == []
    assert client.get("/admin/services").json()[0]["config_pending"]
    assert client.get(url).json()["config_pending"]
    errors = submit(draft, draft["initial_values"], 422)
    assert errors["detail"]["fields"] == {other: "required"}
    assert submit(draft, {**draft["initial_values"], other: False}, 422)["detail"][
        "fields"
    ] == {other: "expected int between -9007199254740991 and 9007199254740991"}
    assert len(client.get(url + "/config/versions").json()) == 1

    values = {key: 1, text_key: "PRODUCTION", other: 8}
    v2 = submit(draft, values)
    assert v2["active_config_version"] == 2
    assert submit(form(), values, 200) == v2
    assert submit(draft, values, 409)["detail"]["code"] == "CONFIG_CONFLICT"
    assert not client.get("/admin/services").json()[0]["config_pending"]
    assert client.post(url + "/stop").is_success
    assert client.post(url + "/start").is_success
    v3 = submit(form(), {**values, key: 5, other: 2})
    assert v3["active_config_version"] == 3
    history = url + "/config/versions"
    assert "PRODUCTION" not in client.get(history).text
    assert "PRODUCTION" not in client.get(url + "/revisions").text
    version = history + "/" + v2["active_config_version_id"]
    detail = client.get(version).json()
    assert detail["values"] == values and detail["compatible"]
    assert set(detail["changed_fields"]) == {key, other}
    restore = client.post(version + "/restore", json=expected(form()))
    assert restore.status_code == 201 and restore.json()["active_config_version"] == 4
    assert form()["initial_values"] == values
    incompatible = history + "/" + legacy["active_config_version_id"] + "/restore"
    assert client.post(incompatible, json=expected(form())).status_code == 409

    # Only the exact remaining class inherits its values. The same-name field
    # from cache_settings must not override it.
    single = publish("single-again")
    assert single["status"] == "READY" and single["config_status"] == "REMOVAL_PENDING"
    single_form = form(single)
    assert single_form["removed_classes"] == ["cache_settings:Settings"]
    assert (
        client.post(
            url + "/config/versions",
            json=dict(
                save(single_form, **single_form["initial_values"]), confirm_removal=True
            ),
        ).status_code
        == 201
    )
    assert form()["initial_values"] == {"count": 1, "suffix": "PRODUCTION"}
    assert form()["active_config_version"] == 5
    restore_release(v3)
    assert form()["initial_values"] == {**values, key: 5, other: 2}
    assert form()["active_config_version_id"] == v3["active_config_version_id"]
    restore_release(legacy)
    assert form()["initial_values"] == {"count": 0, "suffix": "legacy-value"}
    assert form()["active_config_version_id"] == legacy["active_config_version_id"]


def test_multi_config_discovery_and_protocol_guards(tmp_path):
    from pyscripts.service_config import schema_digest, supports_config

    data = artifact(tmp_path, second=True)
    spec = parse_artifact_interface(data["artifact_uri"], data["artifact_digest"])
    assert spec.config_class is None
    assert set(spec.config_schema) == {
        "my_settings:Settings.count",
        "my_settings:Settings.suffix",
        "cache_settings:Settings.count",
    }
    assert "TEST_ONLY" not in spec.model_dump_json()
    manifest = {
        "config_class": None,
        "config_schema": spec.config_schema,
        "config_schema_digest": schema_digest(spec.config_schema),
        "config_protocol": 2,
    }
    assert supports_config(manifest)
    assert not supports_config(dict(manifest, config_protocol=1))
    assert not supports_config(dict(manifest, config_class="service:One"))
    assert not supports_config(dict(manifest, config_schema_digest="invalid"))
    for invalid in ("x", "settings:First.inner.x", "bad:name:m.x"):
        schema = {**spec.config_schema, invalid: {"type": "int"}}
        assert not supports_config(
            dict(
                manifest,
                config_schema=schema,
                config_schema_digest=schema_digest(schema),
            )
        )
    data = artifact(
        tmp_path,
        fields="".join(f"    x{i}: str\n" for i in range(100)),
        second=True,
    )
    with pytest.raises(InterfaceMetadataError, match="100 fields per service"):
        parse_artifact_interface(data["artifact_uri"], data["artifact_digest"])


def test_same_name_recreated_service_cannot_reuse_old_code(console, tmp_path):
    client, url = console
    invoke, calls, _ = local_runtime(client, tmp_path)
    single = artifact(tmp_path, "r1")
    assert client.post(url + "/revisions/import", json=single).is_success
    form = client.get(url + "/config").json()
    assert client.post(
        url + "/config/versions", json=save(form, count=17, suffix="")
    ).is_success
    assert invoke() == 22
    assert client.post(url + "/stop").is_success
    assert client.delete(url).is_success

    created = client.post(
        "/admin/services",
        json={"name": "config-test", "git_url": "https://example.invalid/new.git"},
    )
    assert created.is_success
    new_url = "/admin/services/" + created.json()["id"]
    multi = artifact(tmp_path, "r1", second=True)
    assert client.post(new_url + "/revisions/import", json=multi).is_success
    form = client.get(new_url + "/config").json()
    values = {
        "my_settings:Settings.count": 17,
        "my_settings:Settings.suffix": "",
        "cache_settings:Settings.count": 81,
    }
    assert client.post(
        new_url + "/config/versions", json=save(form, **values)
    ).is_success
    assert invoke() == 103
    assert calls[0].service_id != calls[1].service_id
    assert calls[0].revision_id != calls[1].revision_id


def test_lazy_import_does_not_silently_remove_an_entire_group(console, tmp_path):
    client, url = console
    invoke, _, _ = local_runtime(client, tmp_path)
    eager = artifact(tmp_path, "eager", second=True)
    assert client.post(url + "/revisions/import", json=eager).is_success
    form = client.get(url + "/config").json()
    values = {
        "my_settings:Settings.count": 17,
        "my_settings:Settings.suffix": "",
        "cache_settings:Settings.count": 81,
    }
    assert client.post(url + "/config/versions", json=save(form, **values)).is_success
    assert invoke() == 103
    lazy = artifact(tmp_path, "lazy", second=True, lazy=True)
    pending = client.post(url + "/revisions/import", json=lazy).json()
    assert (pending["status"], pending["config_status"]) == ("READY", "REMOVAL_PENDING")
    assert not pending["can_activate"]
    assert client.get("/admin/services").json()[0]["config_pending"]
    assert client.get(url).json()["config_pending"]
    target = client.get(url + "/config", params={"revision_id": pending["id"]}).json()
    assert target["removed_classes"] == ["cache_settings:Settings"]
    assert (
        client.post(url + "/revisions/" + pending["id"] + "/activate").status_code
        == 409
    )
    refused = client.post(
        url + "/config/versions", json=save(target, **target["initial_values"])
    )
    assert refused.status_code == 409
    assert refused.json()["detail"]["code"] == "CONFIG_REMOVAL_PENDING"
    assert client.get(url + "/config").json()["active_config_version"] == 1
    assert invoke() == 103


def test_restore_does_not_copy_one_class_to_another_with_same_fields(console, tmp_path):
    client, url = console
    versions = url + "/config/versions"
    first = artifact(tmp_path, "only-db", fields="    count: int\n")
    assert client.post(url + "/revisions/import", json=first).is_success
    form = client.get(url + "/config").json()
    original = client.post(versions, json=save(form, count=17)).json()
    both = artifact(tmp_path, "both", fields="    count: int\n", second=True)
    rev = client.post(url + "/revisions/import", json=both).json()
    form = client.get(url + "/config", params={"revision_id": rev["id"]}).json()
    values = {"my_settings:Settings.count": 17, "cache_settings:Settings.count": 81}
    assert client.post(versions, json=save(form, **values)).is_success
    cache = artifact(tmp_path, "only-cache", fields="", second=True)
    rev = client.post(url + "/revisions/import", json=cache).json()
    form = client.get(url + "/config", params={"revision_id": rev["id"]}).json()
    assert form["initial_values"] == {"count": 81}
    assert client.post(
        versions, json=dict(save(form, count=81), confirm_removal=True)
    ).is_success
    active = client.get(url + "/config").json()
    link = versions + "/" + original["active_config_version_id"]
    detail = client.get(link).json()
    assert not detail["compatible"]
    refused = client.post(link + "/restore", json=expected(active))
    assert refused.status_code == 409
    assert refused.json()["detail"]["code"] == "CONFIG_SCHEMA_MISMATCH"
    assert client.get(url + "/config").json()["initial_values"] == {"count": 81}
    # A complete historical release has its own code and can still be restored.
    release = url + "/releases/" + original["release_id"] + "/restore"
    history = client.get(url + "/releases").json()
    assert history[-1]["removed_classes"] == ["cache_settings:Settings"]
    assert client.post(release, json=expected(active)).status_code == 409
    assert client.post(
        release, json=dict(expected(active), confirm_removal=True)
    ).is_success
    assert client.get(url + "/config").json()["initial_values"] == {"count": 17}


def test_legacy_sdk_pin_allows_recovery_but_not_new_publication(
    console, tmp_path, registered_profile, monkeypatch
):
    client, url = console
    legacy = artifact(tmp_path, "legacy", dependency="pyscripts-hook==0.2.2")
    with monkeypatch.context() as patch:
        patch.setattr("pyscripts.repository.SDK_VERSION", "0.2.2")
        patch.setattr("pyscripts.runtime.profiles.SDK_VERSION", "0.2.2")
        patch.setattr("pyscripts.interface_metadata.SDK_VERSION", "0.2.2")
        assert client.post(url + "/revisions/import", json=legacy).is_success
        form = client.get(url + "/config").json()
        old = client.post(
            url + "/config/versions", json=save(form, count=7, suffix="")
        ).json()

    # Real 0.2.2 manifests have no record of the version or capabilities.
    async def simulate_legacy_manifest():
        import uuid

        from pyscripts.db import session_scope
        from pyscripts.models import Revision

        async with session_scope(client.app.state.session_factory) as session:
            record = await session.get(Revision, uuid.UUID(old["active_revision_id"]))
            assert record.manifest["sdk_version"] == "0.2.2"
            assert "config" in record.manifest["required_capabilities"]
            record.manifest = {
                key: value
                for key, value in record.manifest.items()
                if key not in {"sdk_version", "required_capabilities"}
            }

    client.portal.call(simulate_legacy_manifest)
    assert (
        client.get(url + "/revisions").json()[0]["incompatible_sdk_constraint"]
        == "==0.2.2"
    )
    new = artifact(tmp_path, "new", second=True)
    rev = client.post(url + "/revisions/import", json=new).json()
    form = client.get(url + "/config", params={"revision_id": rev["id"]}).json()
    data = {**form["initial_values"], "cache_settings:Settings.count": 4}
    assert client.post(url + "/config/versions", json=save(form, **data)).is_success
    active = client.get(url + "/config").json()
    restore = client.post(
        url + "/releases/" + old["release_id"] + "/restore",
        json=dict(expected(active), confirm_removal=True),
    )
    assert restore.is_success, restore.text
    assert client.get(url + "/config").json()["initial_values"]["count"] == 7
    v2 = client.post(
        "/admin/runtime-labels/" + registered_profile["label_id"] + "/versions", json={}
    ).json()
    switch = client.post("/admin/runtime-profile-versions/" + v2["id"] + "/activate")
    assert switch.is_success, switch.text
    retry = client.post(url + "/revisions/import", json=dict(legacy, revision="retry"))
    assert retry.status_code == 422 and "does not satisfy" in retry.text


def test_unfillable_schema_rejected_before_revision_is_created(console, tmp_path):
    client, url = console
    long_name = "C" + "x" * 680
    fields = "".join(f"    k{i}: int\n" for i in range(99))
    data = artifact(
        tmp_path,
        fields="    count: int\n",
        extra=f"@config\nclass {long_name}:\n{fields}",
    )
    response = client.post(url + "/revisions/import", json=data)
    assert response.status_code == 422
    assert "65536" in response.text
    assert client.get(url + "/revisions").json() == []


def test_single_class_replacement_needs_confirmation_and_new_values(console, tmp_path):
    client, url = console
    first = artifact(tmp_path, "db", fields="    count: int\n")
    assert client.post(url + "/revisions/import", json=first).is_success
    form = client.get(url + "/config").json()
    versions = url + "/config/versions"
    old = client.post(versions, json=save(form, count=17)).json()
    cache = artifact(tmp_path, "cache", fields="", second=True)
    rev = client.post(url + "/revisions/import", json=cache).json()
    form = client.get(url + "/config", params={"revision_id": rev["id"]}).json()
    assert form["removed_classes"] == ["my_settings:Settings"]
    assert form["missing_fields"] == ["count"]
    assert form["initial_values"] == {}
    assert client.post(versions, json=save(form, count=17)).status_code == 409
    assert (
        client.post(versions, json=dict(save(form), confirm_removal=True)).status_code
        == 422
    )
    updated = client.post(
        versions, json=dict(save(form, count=17), confirm_removal=True)
    )
    assert updated.status_code == 201
    assert updated.json()["active_config_version_id"] != old["active_config_version_id"]
