"""Public REST endpoints, compatibility URLs and the generated client contract."""

import asyncio
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi.openapi.models import OpenAPI
from fastapi.testclient import TestClient
from oidc_provider import login_admin
from sqlalchemy import update
from test_service_calls import register
from test_task_upgrade import LocalWorker
from test_tasks import SOURCE, create_token, enable_storage, settings, wait

from pyscripts.api import create_app
from pyscripts.contracts.validation import wire_schema
from pyscripts.db import session_scope
from pyscripts.models import TaskRequest
from pyscripts.runtime.output import ExecutionOutcome

BASE = "/v1/services/jobs/add"


def urls():
    key = str(uuid.uuid4())
    return key, f"{BASE}/{key}", f"/v1/tasks/{key}"


def wrapped(value):
    return {"service": "jobs", "endpoint": "add", "params": {"value": value}}


@pytest.fixture
def rest(tmp_path):
    with TestClient(create_app(settings(tmp_path))) as client:
        login_admin(client)
        sid = register(client, tmp_path, "jobs", SOURCE)
        _, auth = create_token(client)
        objects = enable_storage(client.app)
        client.app.state.profile_scheduler = LocalWorker(tmp_path / "worker")
        yield client, sid, auth, objects


@pytest.mark.parametrize("old_first", [False, True])
def test_aliases_share_id_snapshot_and_result_permissions(rest, tmp_path, old_first):
    client, sid, auth, objects = rest
    _, other = create_token(client)
    key, submit, status = urls()
    read = submit + "/result"
    legacy = status + "/result"
    registrations = [(submit, {"value": 5}), (status, wrapped(5))]
    if old_first:
        registrations.reverse()
    scheduler = client.app.state.profile_scheduler
    scheduler.execute = AsyncMock(wraps=scheduler.execute)
    objects.get_object = Mock(wraps=objects.get_object)
    first = client.put(registrations[0][0], json=registrations[0][1], headers=auth)
    assert first.status_code == 201, first.text
    assert first.headers["Location"] == first.json()["status_url"] == status
    assert first.json()["result_url"] == read
    info = wait(client, status, auth)
    assert info["status"] == "SUCCEEDED" and info["result_url"] == read
    assert info["status_url"] == status
    assert client.get(read).status_code == 401
    assert client.get(read, headers=other).status_code == 404
    assert client.put(submit, headers=other, json={"value": 5}).status_code == 404
    for alias in (submit.replace("jobs", "other"), submit.replace("/add/", "/check/")):
        missing = client.get(alias + "/result", headers=auth)
        assert (
            missing.status_code == 404
            and missing.json()["error_code"] == "TASK_NOT_FOUND"
        )
        conflict = client.put(alias, headers=auth, json={"value": 5})
        assert (
            conflict.status_code == 409
            and conflict.json()["error_code"] == "TASK_ID_CONFLICT"
        )
    assert client.put(submit, headers=auth, json={"value": 6}).status_code == 409
    objects.get_object.assert_not_called()
    # Remove the original endpoint in the next release, then stop the service.
    register(
        client,
        tmp_path,
        "jobs",
        SOURCE.replace("def add(", "def newer("),
        service_id=sid,
        revision="v2",
    )
    assert BASE not in client.get("/v1/openapi.json").json()["paths"]
    assert client.post(BASE, headers=auth, json={"value": 5}).status_code == 404
    saved = client.get(read, headers=auth)
    assert saved.status_code == 200 and saved.headers["cache-control"] == "no-store"
    assert saved.json()["result"] == 7 and saved.json()["revision"] == "v1"
    assert saved.json()["task_id"] == saved.json()["request_id"] == key
    assert client.post(f"/admin/services/{sid}/stop").is_success
    again = client.put(registrations[1][0], json=registrations[1][1], headers=auth)
    assert again.status_code == 200 and again.json() == info
    assert client.get(read, headers=auth).json() == saved.json()
    assert client.get(legacy, headers=auth).json() == {
        **saved.json(),
        "endpoint": "add",
    }
    scheduler.execute.assert_awaited_once()

    async def expire():
        async with session_scope(client.app.state.session_factory) as session:
            await session.execute(
                update(TaskRequest).values(
                    result_expires_at=datetime.now(UTC) - timedelta(seconds=1)
                )
            )

    client.portal.call(expire)
    for path in (read, legacy):
        expired = client.get(path, headers=auth)
        assert (
            expired.status_code == 410
            and expired.json()["error_code"] == "RESULT_EXPIRED"
        )
    assert client.get(status, headers=auth).json()["available_formats"] == []
    assert client.put(submit, headers=auth, json={"value": 5}).status_code == 200
    scheduler.execute.assert_awaited_once()


def test_concurrent_old_and_new_requests_admit_once(rest):
    client, _, auth, objects = rest
    _, submit, status = urls()
    release = asyncio.Event()
    calls = []

    async def blocked(target, key, params):
        calls.append(key)
        await release.wait()
        return ExecutionOutcome(True, 4)

    client.app.state.profile_scheduler.execute = blocked

    def register_task(i):
        url, body = (submit, {"value": 2}) if i % 2 else (status, wrapped(2))
        return client.put(url, headers=auth, json=body)

    try:
        with ThreadPoolExecutor(max_workers=6) as pool:
            replies = list(pool.map(register_task, range(6)))
        assert sorted(r.status_code for r in replies) == [200] * 5 + [201]
        assert all(r.headers["location"] == status for r in replies)
        assert client.get(status, headers=auth).json()["status"] == "RUNNING"
        for path in (submit, status):
            pending = client.get(path + "/result", headers=auth)
            assert pending.status_code == 202 and pending.headers["retry-after"] == "1"
            assert pending.json() == {"error_code": "RESULT_NOT_READY"}
        assert not objects.uploads
    finally:
        client.portal.call(release.set)
    assert wait(client, status, auth)["status"] == "SUCCEEDED"
    assert len(calls) == 1


def test_invalid_requests_do_not_claim_task_id(rest, monkeypatch):
    client, _, auth, _ = rest
    _, submit, status = urls()
    assert client.put(submit, json={}).status_code == 401
    assert client.put(BASE + "/bad", headers=auth, json={}).status_code == 422
    assert client.get(BASE + "/bad/result", headers=auth).status_code == 422
    for body in (
        "null",
        "[]",
        "{}",
        '{"value":false}',
        '{"value":1,"value":1}',
        '{"value":NaN}',
        '{"value":1,"other":2}',
        '{"params":{"value":1}}',
    ):
        assert client.put(submit, content=body, headers=auth).status_code == 422
    assert client.put(submit, json=wrapped(1), headers=auth).status_code == 422
    with monkeypatch.context() as patch:
        patch.setattr(client.app.state.tasks.settings, "task_max_bytes", 8)
        assert client.put(submit, json={"value": 1}, headers=auth).status_code == 413
    assert client.get(status, headers=auth).status_code == 404
    assert client.put(submit, json={"value": 1}, headers=auth).status_code == 201
    assert wait(client, status, auth)["status"] == "SUCCEEDED"


@pytest.mark.parametrize("strict", [False, True])
def test_business_keys_and_sync_response_shape(tmp_path, strict):
    cfg = settings(tmp_path, sync_rest_task_id=not strict)
    with TestClient(create_app(cfg)) as client:
        login_admin(client)
        register(
            client,
            tmp_path,
            "jobs",
            """
@hook(io_types=[IOType.Rest])
def add(service: Int64, endpoint: Int64, params: Int64, task_id: Int64) -> Int64:
    if task_id < 0:
        raise ValueError("failed")
    return service + endpoint + params + task_id
""",
        )
        _, auth = create_token(client)
        enable_storage(client.app)
        client.app.state.profile_scheduler = LocalWorker(tmp_path / "worker")
        for value in (1, -1):
            key, submit, status = urls()
            body = {"service": 4, "endpoint": 3, "params": 2, "task_id": value}
            sync = client.post(BASE, headers=auth, json=body).json()
            assert client.put(submit, headers=auth, json=body).status_code == 201
            wait(client, status, auth)
            again = client.put(
                status,
                headers=auth,
                json={**wrapped(0), "params": dict(reversed(list(body.items())))},
            )
            assert again.status_code == 200
            result = client.get(submit + "/result", headers=auth).json()
            assert result.keys() == sync.keys()
            assert result["request_id"] == key
            assert ("task_id" in result) == ("error_detail" in result) == (not strict)
            assert (
                result["status"]
                == sync["status"]
                == ("SUCCEEDED" if value > 0 else "FAILED")
            )
            assert result["result"] == sync["result"] == (10 if value > 0 else None)
            assert result["error"] == sync["error"]
            assert client.get(status + "/result", headers=auth).json()["task_id"] == key


def test_public_discovery_and_endpoint_contract(rest):
    client, _, _, _ = rest
    client.cookies.clear()
    catalog = client.get("/v1/catalog").json()[0]["endpoints"]
    endpoint = next(x for x in catalog if x["id"] == "add")
    assert endpoint["rest_path"] == BASE
    assert (
        endpoint["rest_task_path"]
        == endpoint["rest_status_path"]
        == "/v1/tasks/{task_id}"
    )
    assert endpoint["rest_submit_path"] == BASE + "/{task_id}"
    assert endpoint["rest_result_path"] == BASE + "/{task_id}/result"
    contract = client.get("/v1/openapi.json").json()
    OpenAPI.model_validate(contract)
    paths = contract["paths"]
    assert "/admin/services" not in paths and contract["security"] == [{"apiToken": []}]
    post = paths[BASE]["post"]
    put = paths[endpoint["rest_submit_path"]]["put"]
    get = paths[endpoint["rest_result_path"]]["get"]
    assert post["requestBody"] == put["requestBody"]
    assert post["responses"]["200"] == get["responses"]["200"]
    assert (
        put["responses"]["200"]
        == paths[endpoint["rest_status_path"]]["get"]["responses"]["200"]
    )
    assert "201" in put["responses"] and "202" in get["responses"]
    schemas = contract["components"]["schemas"]

    def check_references(value):
        if isinstance(value, dict):
            if "$ref" in value:
                assert value["$ref"].removeprefix("#/components/schemas/") in schemas
            for item in value.values():
                check_references(item)
        elif isinstance(value, list):
            for item in value:
                check_references(item)

    check_references(contract)
    request = schemas["jobs.add.Request"]
    assert request["required"] == ["value"] and not request["additionalProperties"]
    assert request["properties"]["value"]["format"] == "int64"
    assert "result_url" in schemas["TaskInfo"]["properties"]
    assert "result" in schemas["jobs.add.Response"]["properties"]
    assert len(
        {op["operationId"] for ops in paths.values() for op in ops.values()}
    ) == sum(map(len, paths.values()))
    generic = client.get("/openapi.json").json()["paths"]
    assert generic["/v1/tasks/{task_id}"]["put"]["deprecated"]
    assert "put" in generic["/v1/services/{service_name}/{endpoint_id}/{task_id}"]


def test_recursive_openapi_types():
    schema = wire_schema(
        {
            "type": "List",
            "items": {
                "type": "Struct",
                "properties": {
                    "day": {"type": "Date"},
                    "instant": {"type": "DatetimeTz"},
                    "count": {"type": "Uint64"},
                    "rows": {"type": "ArrowTable"},
                },
            },
        }
    )
    fields = schema["items"]["properties"]
    assert fields["day"]["required"] == ["year", "month", "day"]
    assert fields["instant"]["properties"]["offset_minutes"]["minimum"] == -1439
    assert fields["count"]["maximum"] == 2**64 - 1
    assert fields["rows"]["contentEncoding"] == "base64"


def test_result_uses_original_schema_after_republishing_same_path(tmp_path):
    with TestClient(create_app(settings(tmp_path))) as client:
        login_admin(client)
        sid = register(
            client,
            tmp_path,
            "jobs",
            """
@hook(io_types=[IOType.Rest])
def add(value: Int64) -> Int64:
    return value + 1
""",
        )
        _, auth = create_token(client)
        enable_storage(client.app)
        client.app.state.profile_scheduler = LocalWorker(tmp_path / "worker")
        _, submit, status = urls()
        assert client.put(submit, headers=auth, json={"value": 1}).status_code == 201
        before = wait(client, status, auth)
        assert before["revision"] == "v1"
        register(
            client,
            tmp_path,
            "jobs",
            """
@hook(io_types=[IOType.Rest])
def add(start: Int64) -> list[Int64]:
    return [start, start + 1]

@hook(io_types=[IOType.Inner])
def internal(value: Int64) -> Int64:
    return value
""",
            service_id=sid,
            revision="v2",
        )
        schema = client.get("/v1/openapi.json").json()
        assert schema["paths"][BASE]["post"]["x-revision"] == "v2"
        assert "/v1/services/jobs/internal" not in schema["paths"]
        assert schema["components"]["schemas"]["jobs.add.Request"]["required"] == [
            "start"
        ]
        result = schema["components"]["schemas"]["jobs.add.Response"]["properties"][
            "result"
        ]
        assert result["anyOf"][0]["type"] == "array"
        assert client.put(submit, headers=auth, json={"value": 1}).json() == before
        assert client.get(before["result_url"], headers=auth).json()["result"] == 2
        _, new_submit, new_status = urls()
        assert (
            client.put(new_submit, headers=auth, json={"start": 3}).status_code == 201
        )
        after = wait(client, new_status, auth)
        assert after["revision"] == "v2"
        assert client.get(after["result_url"], headers=auth).json()["result"] == [3, 4]
