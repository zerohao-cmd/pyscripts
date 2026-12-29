from __future__ import annotations

import hashlib
import time
import uuid
import zipfile
from concurrent.futures import ThreadPoolExecutor

import ray
from fastapi.testclient import TestClient
from oidc_provider import login_admin
from pydantic import SecretStr
from test_service_config import save

from pyscripts.api import create_app
from pyscripts.config import Settings
from pyscripts.grpc_gateway.server import GrpcInvocationDispatcher
from pyscripts.runtime.loader import EndpointDefinition, VersionedRuntime


def register(
    client, root, name, source, profile="common", service_id=None, revision="v1"
):
    path = root / f"{name}-{revision}.zip"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(
            "pyproject.toml",
            f"""
[project]
name = "{name}"
version = "1.0"
requires-python = ">=3.12"
dependencies = ["pyscripts-hook>=0.2.1"]

[tool.pyscript]
spec_version = 2
runtime = "{profile}"
modules = ["handlers"]
""",
        )
        archive.writestr(
            "handlers.py",
            """
from sc_hook import IOType, Int64, hook, service, ServiceCallError, config
"""
            + source,
        )
    if service_id is None:
        service_id = client.post(
            "/admin/services",
            json={"name": name, "git_url": f"https://example.invalid/{name}.git"},
        ).json()["id"]
    url = "/admin/services/" + service_id
    response = client.post(
        url + "/revisions/import",
        json={
            "revision": revision,
            "artifact_uri": path.as_uri(),
            "artifact_digest": hashlib.sha256(path.read_bytes()).hexdigest(),
        },
    )
    assert response.status_code == 201, response.text
    if "@config" in source:
        configure(client, service_id, 5)
    else:
        activation = client.post(
            url + "/revisions/" + response.json()["id"] + "/activate"
        )
        assert activation.is_success, activation.text
    return service_id


def configure(client, service_id, count):
    url = f"/admin/services/{service_id}/config"
    form = client.get(url).json()
    values = {"handlers:Settings.count": count + 1, "handlers:Offset.count": 1}
    result = client.post(url + "/versions", json=save(form, **values))
    assert result.is_success, result.text
    return client.get(url).json()["active_config_version_id"]


def policy(client, target, caller, *endpoints, expected=200):
    url = f"/admin/services/{target}/callers"
    form = client.get(url).json()
    body = {
        "expected_version": form["version"],
        "grants": [
            {"caller_id": caller, "endpoint_id": endpoint} for endpoint in endpoints
        ],
    }
    result = client.put(url, json=body)
    assert result.status_code == expected, result.text
    return body


FRONT = """
import asyncio
from pathlib import Path

backend = service("backend")

@hook(io_types=[IOType.Rest, IOType.Grpc, IOType.Service])
async def run(value: Int64) -> Int64:
    try:
        if value == -1:
            return await backend.hidden.remote_call(value)
        if value == -2:
            return await backend.calc.remote_call("oops")
        if value == -3:
            return await backend.cycle.remote_call(value)
        if value == -4:
            return await backend.fail.remote_call(value)
        if value == -5:
            return await backend.wrong.remote_call(value)
        if value == -6:
            return sum(await asyncio.gather(*(backend.calc.remote_call(x) for x in [1, 2])))
        if value == -7:
            return await backend.slow.remote_call(value)
        if value == -8:
            return await backend.calc.remote_call(value, 1)
        if value == -9:
            return await backend.limited.remote_call(value)
        if value == -10:
            try:
                return await slow_local.remote_call(value)
            except TimeoutError:
                return -106
        result = await local.remote_call(value) if value == 9 else await backend.calc.remote_call(value=value)
        if value == 9:
            marker = Path(MARKER)
            marker.touch()
            while marker.exists():
                await asyncio.sleep(0.01)
            result += await backend["calc"].remote_call(value)
        return result
    except ServiceCallError as e:
        return {"PERMISSION_DENIED": -101, "INVALID_ARGUMENT": -102, "CHILD_FAILED": -103,
                "INVALID_RESULT": -104, "TIMEOUT": -105}.get(e.code, -199)

@hook(io_types=[IOType.Inner], time_out=0.05)
async def slow_local(value: Int64) -> Int64:
    await asyncio.sleep(2)
    return value

@hook(io_types=[IOType.Rest], time_out=0.05)
async def limited_root(value: Int64) -> Int64:
    await asyncio.sleep(2)
    return value

@hook(io_types=[IOType.Rest], time_out=5)
async def extended_root(value: Int64) -> Int64:
    await asyncio.sleep(0.15)
    return value

@hook(io_types=[IOType.Inner])
async def local(value: Int64) -> Int64:
    return await backend.calc.remote_call(value=value)
"""

BACK = """
import asyncio

@config
class Settings:
    count: int = 999

settings = Settings()

@config
class Offset:
    count: int

offset = Offset()

@hook(io_types=[IOType.Service])
async def calc(value: Int64, *, extra: Int64 = 0) -> Int64:
    print("backend io")
    return await service("math-core").sub.remote_call(value + settings.count - offset.count + extra, offset=2)

@hook(io_types=[IOType.Inner])
async def hidden(value: Int64) -> Int64:
    return value

@hook(io_types=[IOType.Service])
async def cycle(value: Int64) -> Int64:
    return await service("frontend").run.remote_call(value)

@hook(io_types=[IOType.Service])
async def fail(value: Int64) -> Int64:
    raise RuntimeError("private exception")

@hook(io_types=[IOType.Service])
async def wrong(value: Int64) -> Int64:
    return "wrong result"

@hook(io_types=[IOType.Service], time_out=0.1)
async def limited(value: Int64) -> Int64:
    await asyncio.sleep(2)
    return value

@hook(io_types=[IOType.Service])
async def slow(value: Int64) -> Int64:
    await asyncio.sleep(60)
    return value
"""

MATH = """
@hook(io_types=[IOType.Service])
def sub(z: Int64, offset: Int64) -> Int64:
    print("math compute")
    return z - offset
"""


def test_service_calls_end_to_end(tmp_path):
    namespace = uuid.uuid4().hex
    settings = Settings(
        database_url=SecretStr(f"sqlite+aiosqlite:///{tmp_path / 'test.db'}"),
        grpc_enabled=False,
        ray_use_label_selector=False,
        ray_namespace=namespace,
        require_registered_runtime_profiles=False,
        actor_cache_root=tmp_path / "cache",
        actor_max_per_profile=1,
        invocation_timeout_seconds=30,
        contract_cache_root=tmp_path / "contracts",
    )
    ray.init(num_cpus=4, namespace=namespace, include_dashboard=False)
    try:
        with TestClient(create_app(settings)) as client:
            login_admin(client)
            marker = tmp_path / "waiting"
            front = register(
                client, tmp_path, "frontend", FRONT.replace("MARKER", repr(str(marker)))
            )
            back = register(client, tmp_path, "backend", BACK)
            math = register(client, tmp_path, "math-core", MATH, "math-pool")
            token = client.post("/admin/api-tokens", json={"name": "app"}).json()[
                "token"
            ]
            headers = {"Authorization": "Bearer " + token}

            def invoke(value, status=200):
                response = client.post(
                    "/v1/services/frontend/run", json={"value": value}, headers=headers
                )
                assert response.status_code == status, (
                    response.text,
                    client.get("/admin/invocations").text,
                )
                if status == 200:
                    assert response.json()["status"] == "SUCCEEDED", response.text
                return response.json().get("result")

            def trace():
                invocation = client.get("/admin/invocations").json()[0]
                response = client.get(
                    "/admin/invocations/" + invocation["id"] + "/calls"
                )
                assert response.is_success, response.text
                assert "private exception" not in response.text
                return response.json()

            assert "math-core" not in client.get("/v1/catalog", headers=headers).text
            assert (
                client.post(
                    "/v1/services/backend/calc", headers=headers, json={"value": 2}
                ).status_code
                == 404
            )
            assert invoke(2) == -101
            assert trace()[0]["code"] == "PERMISSION_DENIED"
            policy(client, back, front, "hidden", expected=422)
            policy(client, back, back, "calc", expected=422)
            previous = policy(
                client, back, front, "calc", "cycle", "fail", "wrong", "slow", "limited"
            )
            assert (
                client.put(f"/admin/services/{back}/callers", json=previous).status_code
                == 409
            )
            policy(client, math, back, "sub")
            policy(client, front, back, "run")
            assert client.patch(
                f"/admin/services/{front}/endpoints/run/invocation-policy",
                json={"retention_count": 100},
            ).is_success
            value = invoke(2)
            calls = trace()
            assert value == 5, calls
            assert [c["service"] for c in calls] == ["backend", "math-core"]
            assert calls[1]["parent_id"] == calls[0]["id"]
            assert calls[1]["runtime_profile"] == "math-pool"
            assert "logs" not in calls[1]
            assert calls[0]["config_version_id"] and not calls[1]["config_version_id"]
            assert len(client.get("/admin/invocations").json()) == 2
            assert invoke(-1) == -101
            assert invoke(-2) == -102
            assert invoke(-3) == -103
            assert trace()[-1]["code"] == "CALL_CYCLE"
            assert invoke(-4) == -103
            assert invoke(-5) == -104
            assert invoke(-6) == 9
            assert invoke(-8) == -102
            assert invoke(-9) == -105
            assert trace()[0]["status"] == "TIMED_OUT"
            assert invoke(-10) == -106
            detail = client.get(f"/admin/services/{front}").json()
            assert detail["invocation_timeout_seconds"] == 30
            endpoints = {e["id"]: e for e in detail["endpoints"]}
            assert "time_out" not in endpoints["run"]
            assert endpoints["limited_root"]["time_out"] == 0.05
            catalog = client.get("/v1/catalog").json()
            public = next(s for s in catalog if s["name"] == "frontend")
            advertised = {e["id"]: e for e in public["endpoints"]}
            assert advertised["run"]["timeout_seconds"] == 30
            assert advertised["run"]["timeout_source"] == "global"
            assert advertised["limited_root"]["timeout_seconds"] == 0.05
            assert advertised["limited_root"]["timeout_source"] == "hook"
            assert client.post(
                "/v1/services/frontend/limited_root", json={"value": 1}, headers=headers
            ).status_code == 504
            assert client.get("/admin/invocations").json()[0]["status"] == "TIMED_OUT"
            # A longer Hook budget must also reach the Ray router.
            settings.invocation_timeout_seconds = 0.05
            try:
                extended = client.post(
                    "/v1/services/frontend/extended_root", json={"value": 1}, headers=headers
                )
                assert extended.status_code == 200, extended.text
                assert extended.json()["result"] == 1
            finally:
                settings.invocation_timeout_seconds = 30
            check_grpc(client, tmp_path, token)
            assert [c["service"] for c in trace()] == ["backend", "math-core"]
            with ThreadPoolExecutor(max_workers=1) as pool:
                result = pool.submit(invoke, 9)
                try:
                    deadline = time.monotonic() + 10
                    while not marker.exists():
                        assert time.monotonic() < deadline
                        time.sleep(0.01)
                    version = configure(client, back, 10)
                    # The downstream call has returned, but the live root can
                    # still reuse its original binding after the config change.
                    live = client.get(f"/admin/services/{back}/runtime").json()
                    assert live["router_available"]
                    current, old = live["versions"][:2]
                    assert current["config_version_id"] == version
                    assert current["state"] == "CURRENT"
                    assert old["state"] == "DRAINING"
                    assert old["cross_service"] == 0
                    assert old["pinned_roots"] == 1
                    assert old["config_version_id"] == calls[0]["config_version_id"]
                    assert client.get(f"/admin/services/{front}/runtime").json()[
                        "summary"
                    ]["incoming"] == 1
                finally:
                    marker.unlink(missing_ok=True)
                assert result.result() == 24
                assert {
                    c["config_version_id"] for c in trace() if c["service"] == "backend"
                } == {calls[0]["config_version_id"]}
            assert invoke(2) == 10
            assert trace()[0]["config_version_id"] == version
            # Even a previously pinned target must honor a live revocation.
            with ThreadPoolExecutor(max_workers=1) as pool:
                result = pool.submit(invoke, 9)
                try:
                    deadline = time.monotonic() + 10
                    while not marker.exists():
                        assert time.monotonic() < deadline
                        time.sleep(0.01)
                    policy(client, back, front)
                finally:
                    marker.unlink(missing_ok=True)
                assert result.result() == -101
                assert trace()[-1]["code"] == "PERMISSION_DENIED"
            policy(client, back, front, "calc", "slow")
            settings.invocation_timeout_seconds = 0.5
            invoke(-7, 504)
            settings.invocation_timeout_seconds = 30
            assert invoke(2) == 10
            policy(client, back, front)
            assert invoke(2) == -101
            policy(client, back, front, "calc")
            assert client.post(f"/admin/services/{back}/stop").is_success
            assert invoke(2) == -101
            assert client.post(f"/admin/services/{back}/start").is_success
            assert invoke(2) == 10
            register(
                client,
                tmp_path,
                "backend",
                BACK.replace("IOType.Service", "IOType.Inner"),
                service_id=back,
                revision="v2",
            )
            assert not client.get(f"/admin/services/{back}/callers").json()["grants"]
    finally:
        ray.shutdown()


def check_grpc(client, tmp_path, token):
    state = client.app.state
    route = next(iter(state.grpc_routes.snapshot().values()))
    target = route.target
    runtime = VersionedRuntime(tmp_path / "grpc")
    loaded = client.portal.call(
        runtime.ensure_loaded,
        target.service_name,
        target.revision,
        target.artifact_uri,
        target.artifact_digest,
        [EndpointDefinition.from_manifest(m) for m in target.endpoint_manifest],
    )
    codec = loaded.grpc_codecs["run"]

    class Context:
        def invocation_metadata(self):
            return (("authorization", "Bearer " + token),)

        def set_trailing_metadata(self, metadata):
            assert ("pyscripts-status", "SUCCEEDED") in metadata

        async def abort(self, status, message):
            raise AssertionError(message)

    dispatch = GrpcInvocationDispatcher(
        state.session_factory, state.profile_scheduler, 20
    )
    output = client.portal.call(
        dispatch, route, codec.request_type(value=8).SerializeToString(), Context()
    )
    assert codec.response_type.FromString(output).result == 11
