from __future__ import annotations

import hashlib
import asyncio
import subprocess
import zipfile
from pathlib import Path

from fastapi.testclient import TestClient
from oidc_provider import callback_url, login_admin
from pydantic import SecretStr
import httpx
import pytest

from pyscripts.api import create_app
from pyscripts.config import Settings
from pyscripts.runtime.output import CapturedLogChunk, ExecutionOutcome


async def test_cancelled_http_invocation_is_finalized(tmp_path):
    artifact, digest = build_artifact(tmp_path)
    app = create_app(Settings(
        database_url=SecretStr(f"sqlite+aiosqlite:///{tmp_path / 'cancel.db'}"),
        grpc_enabled=False, ray_use_label_selector=False,
        require_registered_runtime_profiles=False,
    ))
    entered = asyncio.Event()

    class WaitingScheduler:
        async def execute(self, target, request_id, params):
            entered.set()
            await asyncio.Event().wait()

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://testserver") as client:
            start = await client.get("/auth/oidc/login")
            callback = await asyncio.to_thread(callback_url, start)
            assert (await client.get(callback)).headers["location"] == "/"
            service = (await client.post('/admin/services', json={"name": "cancel-service", "git_url": "https://example.invalid/cancel.git"})).json()
            published = await client.post(f"/admin/services/{service['id']}/revisions/import", json={"revision": "cancel-rev", "artifact_uri": artifact.as_uri(), "artifact_digest": digest})
            assert published.status_code == 201
            token = (await client.post('/admin/api-tokens', json={"name": "cancel-test"})).json()['token']
            app.state.profile_scheduler = WaitingScheduler()
            invocation = asyncio.create_task(client.post('/v1/services/cancel-service/run', json={"value": 1}, headers={"Authorization": "Bearer " + token}))
            await asyncio.wait_for(entered.wait(), 2)
            invocation.cancel()
            with pytest.raises(asyncio.CancelledError):
                await invocation
            records = (await client.get('/admin/invocations')).json()
            assert records[0]['status'] == 'CANCELLED'


class FakeArtifactStore:
    def __init__(self) -> None:
        self.published: list[tuple[str, str]] = []

    def publish(self, source_uri: str, expected_digest: str) -> str:
        self.published.append((source_uri, expected_digest))
        return f"s3://pyscripts/sha256/{expected_digest}.zip"

    def publish_blob(
        self,
        source_uri: str,
        expected_digest: str,
        *,
        category: str,
        suffix: str,
        content_type: str,
    ) -> str:
        del content_type
        self.published.append((source_uri, expected_digest))
        digest = expected_digest.removeprefix("sha256:")
        return f"s3://pyscripts/{category}/sha256/{digest}{suffix}"

    def distribution_uri(self, stored_uri: str) -> str:
        return stored_uri


def build_artifact(
    tmp_path: Path,
    *,
    name: str = "service",
    task_type: str = "io",
) -> tuple[Path, str]:
    artifact = tmp_path / f"{name}.zip"
    pyproject = (
        "[project]\n"
        f'name = "{name}"\n'
        'version = "1.0.0"\n'
        'requires-python = ">=3.12,<3.13"\n'
        "\n[tool.pyscript]\n"
        "spec_version = 2\n"
        'runtime = "py312-test"\n'
        'module = "service"\n'
    )
    function = (
        "async def run(value: Int64) -> Int64: return value\n"
        if task_type == "io"
        else "def run(value: Int64) -> Int64: return value\n"
    )
    with zipfile.ZipFile(artifact, "w") as archive:
        archive.writestr("pyproject.toml", pyproject)
        archive.writestr(
            "service.py",
            "from sc_hook import Int64, IOType, hook\n"
            "@hook(io_types=[IOType.Rest])\n"
            + function,
        )
    return artifact, hashlib.sha256(artifact.read_bytes()).hexdigest()


def test_control_plane_vertical_slice(tmp_path: Path) -> None:
    database = tmp_path / "api.db"
    artifact, digest = build_artifact(
        tmp_path,
        name="math-service",
        task_type="compute",
    )
    app = create_app(
        Settings(
            database_url=SecretStr(f"sqlite+aiosqlite:///{database}"),
            auto_create_schema=True,
            ray_use_label_selector=False,
            require_registered_runtime_profiles=False,
            grpc_host="127.0.0.1",
            grpc_port=0,
        )
    )

    with TestClient(app) as client:
        assert app.state.grpc_gateway.bound_port is not None
        assert client.get("/admin/services").status_code == 401
        login_admin(client)
        assert client.post("/admin/password", json={}).status_code in (404, 405)
        assert client.post("/auth/login", json={}).status_code in (404, 405)
        rejected_service = client.post(
            "/admin/services",
            json={
                "name": "ssh-service",
                "git_url": "ssh://git@example.invalid/math.git",
            },
        )
        assert rejected_service.status_code == 422
        assert rejected_service.json()["detail"][0]["loc"] == ["body", "git_url"]
        service_response = client.post(
            "/admin/services",
            json={
                "name": "math-service",
                "git_url": "https://example.invalid/math.git",
                "git_branch": "release/v1",
                "tracking_mode": "manual",
            },
        )
        assert service_response.status_code == 201
        service = service_response.json()
        assert service["created_at"]
        assert service["git_branch"] == "release/v1"
        rejected_update = client.patch(
            f"/admin/services/{service['id']}",
            json={"git_url": "git@example.invalid:math.git"},
        )
        assert rejected_update.status_code == 422
        assert client.get(f"/admin/services/{service['id']}").json()["git_url"] == (
            "https://example.invalid/math.git"
        )

        revision_response = client.post(
            f"/admin/services/{service['id']}/revisions/import",
            json={
                "revision": "0123456789abcdef",
                "artifact_uri": artifact.as_uri(),
                "artifact_digest": digest,
            },
        )
        assert revision_response.status_code == 201
        revision = revision_response.json()
        assert revision["status"] == "ACTIVE"

        activation_response = client.post(
            f"/admin/services/{service['id']}/revisions/{revision['id']}/activate"
        )
        assert activation_response.status_code == 200
        assert activation_response.json()["status"] == "ACTIVE"

        services = client.get("/admin/services")
        assert services.status_code == 200
        assert services.json()[0]["active_revision_id"] == revision["id"]

        revisions = client.get(f"/admin/services/{service['id']}/revisions")
        assert revisions.status_code == 200
        assert revisions.json()[0]["revision"] == "0123456789abcdef"
        assert revisions.json()[0]["endpoints"][0]["task_type"] == "compute"
        endpoint = revisions.json()[0]["endpoints"][0]
        assert endpoint["value"] == {"type": "Int64"}
        assert "request_schema" not in endpoint

        detail = client.get(f"/admin/services/{service['id']}")
        assert detail.status_code == 200
        assert detail.json()["revision_count"] == 1
        assert detail.json()["active_revision"]["id"] == revision["id"]
        assert detail.json()["endpoints"][0]["id"] == "run"

        missing_interval = client.patch(
            f"/admin/services/{service['id']}",
            json={"tracking_mode": "poll"},
        )
        assert missing_interval.status_code == 422
        updated = client.patch(
            f"/admin/services/{service['id']}",
            json={
                "tracking_mode": "poll",
                "check_interval_seconds": 90,
                "git_url": "https://example.invalid/math-v2.git",
                "git_branch": "develop",
            },
        )
        assert updated.status_code == 200, updated.text
        assert updated.json()["tracking_mode"] == "poll"
        assert updated.json()["check_interval_seconds"] == 90
        assert updated.json()["git_url"].endswith("math-v2.git")
        assert updated.json()["git_branch"] == "develop"
        assert updated.json()["endpoints"][0]["id"] == "run"

        default_branch = client.patch(
            f"/admin/services/{service['id']}",
            json={"git_branch": None},
        )
        assert default_branch.status_code == 200
        assert default_branch.json()["git_branch"] is None

        manual = client.patch(
            f"/admin/services/{service['id']}",
            json={"tracking_mode": "manual"},
        )
        assert manual.status_code == 200
        assert manual.json()["check_interval_seconds"] is None

        invalid_branch = client.patch(
            f"/admin/services/{service['id']}",
            json={"git_branch": "../invalid"},
        )
        assert invalid_branch.status_code == 422

        stopped = client.post(f"/admin/services/{service['id']}/stop")
        assert stopped.status_code == 200
        assert stopped.json()["status"] == "STOPPED"
        assert stopped.json()["active_revision_id"] == revision["id"]

        token_response = client.post(
            "/admin/api-tokens",
            json={"name": "integration-test"},
        )
        assert token_response.status_code == 201
        token_record = token_response.json()
        access_headers = {"Authorization": f"Bearer {token_record['token']}"}
        assert token_record["token"].startswith("pst_")
        assert token_record["active"] is True
        assert token_record["token"] not in client.get("/admin/api-tokens").text

        unavailable = client.post(
            "/v1/services/math-service/run",
            json={"value": 42},
            headers=access_headers,
        )
        assert unavailable.status_code == 404

        selected_while_stopped = client.post(
            f"/admin/services/{service['id']}/revisions/{revision['id']}/activate"
        )
        assert selected_while_stopped.status_code == 200
        still_stopped = client.get(f"/admin/services/{service['id']}")
        assert still_stopped.json()["status"] == "STOPPED"

        started = client.post(f"/admin/services/{service['id']}/start")
        assert started.status_code == 200
        assert started.json()["status"] == "ACTIVE"
        assert started.json()["active_revision_id"] == revision["id"]

        duplicate_start = client.post(f"/admin/services/{service['id']}/start")
        assert duplicate_start.status_code == 409

        invocations = client.get("/admin/invocations")
        assert invocations.status_code == 200
        assert invocations.json() == []

        actor_pools = client.get("/admin/actor-pools")
        assert actor_pools.status_code == 200
        assert actor_pools.json() == []

        service_invocations = client.get(
            f"/admin/services/{service['id']}/invocations"
        )
        assert service_invocations.status_code == 200
        assert service_invocations.json() == []

        executions = []

        class FakeScheduler:
            async def execute(self, target, request_id, params):
                executions.append(params)
                return ExecutionOutcome(
                    succeeded=True,
                    value=params["value"],
                    logs=(
                        CapturedLogChunk(0, "STDOUT", "hello from script\n"),
                    ),
                    log_bytes=18,
                )

        app.state.profile_scheduler = FakeScheduler()
        for invalid in ({}, {"value": 1, "extra": 2}, {"value": "secret"},
                        {"value": True}, {"value": 2**63}, {"value": 1.0}):
            rejected = client.post(
                "/v1/services/math-service/run", json=invalid, headers=access_headers,
            )
            assert rejected.status_code == 422
            assert "input" not in rejected.json()["detail"][0]
        assert executions == []
        assert client.get("/admin/invocations").json() == []
        missing_token = client.post(
            "/v1/services/math-service/run",
            json={"value": 42},
        )
        assert missing_token.status_code == 401
        invalid_token = client.post(
            "/v1/services/math-service/run",
            json={"value": 42},
            headers={"Authorization": "Bearer pst_invalid"},
        )
        assert invalid_token.status_code == 401
        assert client.patch(
            f"/admin/services/{service['id']}/endpoints/run/invocation-policy",
            json={"retention_count": 100},
        ).is_success
        invoked = client.post(
            "/v1/services/math-service/run",
            json={"value": 42},
            headers=access_headers,
        )
        assert invoked.status_code == 200, invoked.text
        assert invoked.json()["status"] == "SUCCEEDED"
        assert invoked.json()["error"] is None
        assert invoked.json()["result"] == 42
        assert invoked.json()["logs"][0]["content"] == "hello from script\n"
        assert invoked.json()["log_bytes"] == 18
        assert invoked.json()["logs_truncated"] is False
        request_id = invoked.json()["request_id"]
        records = client.get("/admin/invocations").json()
        assert records[0]["transport"] == "REST"
        assert records[0]["has_logs"] is False
        assert records[0]["log_bytes"] == 0
        logs = client.get(f"/admin/invocations/{request_id}/logs")
        assert logs.status_code == 200
        assert logs.json() == []

        policy = client.patch(
            f"/admin/services/{service['id']}/endpoints/run/invocation-policy",
            json={"retention_count": 1},
        )
        assert policy.status_code == 200, policy.text
        assert policy.json()["retention_count"] == 1
        detail = client.get(f"/admin/services/{service['id']}").json()
        assert detail["endpoints"][0]["log_retention_count"] == 1

        second = client.post(
            "/v1/services/math-service/run",
            json={"value": 43},
            headers=access_headers,
        )
        assert second.status_code == 200
        client.portal.call(app.state.task_dispatcher.cleanup)
        retained = client.get(
            f"/admin/services/{service['id']}/invocations"
        ).json()
        assert len(retained) == 1
        assert retained[0]["id"] == second.json()["request_id"]
        assert client.get(f"/admin/invocations/{request_id}/logs").status_code == 404

        class FailingScheduler:
            async def execute(self, target, request_id, params):
                return ExecutionOutcome(
                    succeeded=False,
                    logs=(CapturedLogChunk(0, "STDERR", "failed step\n"),),
                    log_bytes=12,
                    error_type="ValueError",
                    error_message="invalid input",
                )

        app.state.profile_scheduler = FailingScheduler()
        failed = client.post(
            "/v1/services/math-service/run",
            json={"value": 0},
            headers=access_headers,
        )
        assert failed.status_code == 200
        assert failed.json()["status"] == "FAILED"
        assert failed.json()["error"] == "ValueError: invalid input"
        assert failed.json()["result"] is None
        assert failed.json()["logs"][0]["stream"] == "STDERR"
        assert failed.json()["logs"][0]["content"] == "failed step\n"
        client.portal.call(app.state.task_dispatcher.cleanup)
        retained = client.get(
            f"/admin/services/{service['id']}/invocations"
        ).json()
        assert len(retained) == 1
        assert retained[0]["id"] == failed.json()["request_id"]
        class InvalidResultScheduler:
            async def execute(self, target, request_id, params):
                return ExecutionOutcome(
                    succeeded=True, value=2**63,
                    logs=(CapturedLogChunk(0, "STDOUT", "result log\n"),),
                    log_bytes=11,
                )

        app.state.profile_scheduler = InvalidResultScheduler()
        invalid_result = client.post(
            "/v1/services/math-service/run", json={"value": 1}, headers=access_headers,
        )
        assert invalid_result.status_code == 200
        assert invalid_result.json()["status"] == "FAILED"
        assert "ContractValidationError" in invalid_result.json()["error"]
        assert invalid_result.json()["result"] is None
        assert invalid_result.json()["logs"][0]["content"] == "result log\n"
        revoked = client.delete(f"/admin/api-tokens/{token_record['id']}")
        assert revoked.status_code == 200
        assert revoked.json()["active"] is False
        listed_tokens = client.get("/admin/api-tokens")
        assert listed_tokens.status_code == 200
        assert all(
            token["id"] != token_record["id"] for token in listed_tokens.json()
        )
        rejected = client.post(
            "/v1/services/math-service/run",
            json={"value": 42},
            headers=access_headers,
        )
        assert rejected.status_code == 401


def test_delete_registered_service(tmp_path: Path) -> None:
    app = create_app(
        Settings(
            database_url=SecretStr(
                f"sqlite+aiosqlite:///{tmp_path / 'delete-service.db'}"
            ),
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
                "name": "temporary-service",
                "git_url": "https://example.invalid/temporary.git",
            },
        ).json()

        deleted = client.delete(f"/admin/services/{service['id']}")
        assert deleted.status_code == 204
        assert client.get(f"/admin/services/{service['id']}").status_code == 404
        assert client.get("/admin/services").json() == []
        assert client.delete(f"/admin/services/{service['id']}").status_code == 404


def test_ui_is_served_when_distribution_exists(tmp_path: Path) -> None:
    database = tmp_path / "ui.db"
    ui_dist = tmp_path / "ui-dist"
    ui_dist.mkdir()
    downloads = ui_dist / "assets/examples"
    downloads.mkdir(parents=True)
    with zipfile.ZipFile(downloads / "hello-world.zip", "w") as archive:
        archive.writestr("main.py", "# public example")
    (ui_dist / "index.html").write_text(
        "<!doctype html><title>pyscripts console</title>",
        encoding="utf-8",
    )
    app = create_app(
        Settings(
            database_url=SecretStr(f"sqlite+aiosqlite:///{database}"),
            auto_create_schema=True,
            grpc_enabled=False,
            ray_use_label_selector=False,
            ui_dist_path=ui_dist,
        )
    )

    with TestClient(app) as client:
        docs = Path(__file__).resolve().parents[1] / "docs"
        chapters = [
            "/" + chapter.relative_to(docs).with_suffix("").as_posix().removesuffix("/index")
            for section in ("hook", "reference")
            for chapter in (docs / section).glob("*.md")
        ]
        assert len(chapters) == 14
        routes = ["", "/rest", "/grpc", "/rest/async", "/grpc/async", "/types", *chapters]
        paths = [f"/api-docs{part}{suffix}" for part in routes for suffix in ("", "/")]
        for path in ("/", "/index.html", *paths):
            response = client.get(path)
            assert response.status_code == 200, path
            assert "pyscripts console" in response.text
            assert response.headers["cache-control"] == "no-cache", path
        download = client.get("/assets/examples/hello-world.zip")
        assert download.status_code == 200
        assert download.content == (downloads / "hello-world.zip").read_bytes()
        assert client.get("/api-docs/hook/unknown").status_code == 404


def test_webhook_token_lifecycle_and_provider_events(tmp_path: Path) -> None:
    app = create_app(
        Settings(
            database_url=SecretStr(
                f"sqlite+aiosqlite:///{tmp_path / 'webhook.db'}"
            ),
            grpc_enabled=False,
            ray_use_label_selector=False,
            public_base_url="https://pyscripts.example.com/control",
            webhook_max_body_bytes=1024,
        )
    )

    class FailingGitBuilder:
        def build(self, _git_url: str, _git_branch: str | None = None):
            raise RuntimeError("expected test failure")

    with TestClient(
        app, base_url="https://pyscripts.example.com", root_path="/control"
    ) as client:
        assert client.get("/control/admin/services").status_code == 401
        app.state.git_artifact_builder = FailingGitBuilder()
        login_admin(client)
        service = client.post(
            "/admin/services",
            json={
                "name": "webhook-service",
                "git_url": "https://example.invalid/webhook.git",
                "git_branch": "main",
                "tracking_mode": "webhook",
            },
        ).json()

        initial = client.get(f"/admin/services/{service['id']}/webhook")
        assert initial.status_code == 200
        assert initial.json() == {
            "enabled": False,
            "url": None,
            "configured_at": None,
        }

        rotated = client.post(
            f"/admin/services/{service['id']}/webhook/rotate"
        )
        assert rotated.status_code == 200
        webhook_url = rotated.json()["url"]
        assert webhook_url.startswith(
            f"https://pyscripts.example.com/control/hooks/services/{service['id']}/"
        )
        hook_path = webhook_url.removeprefix("https://pyscripts.example.com/control")

        hidden = client.get(f"/admin/services/{service['id']}/webhook").json()
        assert hidden["enabled"] is True
        assert hidden["url"] is None
        assert hidden["configured_at"] is not None
        assert "webhook_token_hash" not in client.get("/admin/services").text

        assert client.post(
            f"/hooks/services/{service['id']}/wrong-token",
            headers={"X-Gitea-Event": "push"},
            content=b"{}",
        ).status_code == 404

        ignored = client.post(
            hook_path,
            headers={"X-Gitea-Event": "ping"},
            content=b"{}",
        )
        assert ignored.status_code == 202
        assert ignored.json() == {"status": "ignored", "provider": "gitea"}

        too_large = client.post(
            hook_path,
            headers={"X-Gitlab-Event": "Push Hook"},
            content=b"x" * 1025,
        )
        assert too_large.status_code == 413

        wrong_branch = client.post(
            hook_path,
            headers={"X-Gitlab-Event": "Push Hook"},
            json={"ref": "refs/heads/develop"},
        )
        assert wrong_branch.status_code == 202
        assert wrong_branch.json() == {"status": "ignored", "provider": "gitlab"}

        accepted = client.post(
            hook_path,
            headers={"X-Gitlab-Event": "Push Hook"},
            json={"ref": "refs/heads/main"},
        )
        assert accepted.status_code == 202
        assert accepted.json() == {"status": "accepted", "provider": "gitlab"}

        disabled = client.delete(f"/admin/services/{service['id']}/webhook")
        assert disabled.status_code == 200
        assert disabled.json()["enabled"] is False
        assert client.post(
            hook_path,
            headers={"X-Gitea-Event": "push"},
            content=b"{}",
        ).status_code == 404


def test_revision_persists_object_store_reference(tmp_path: Path) -> None:
    artifact_store = FakeArtifactStore()
    artifact, digest = build_artifact(tmp_path, name="stored-service")
    app = create_app(
        Settings(
            database_url=SecretStr(f"sqlite+aiosqlite:///{tmp_path / 'store.db'}"),
            grpc_enabled=False,
            ray_use_label_selector=False,
            require_registered_runtime_profiles=False,
        ),
        artifact_store=artifact_store,
    )

    with TestClient(app) as client:
        login_admin(client)
        service = client.post(
            "/admin/services",
            json={
                "name": "stored-service",
                "git_url": "https://example.invalid/stored.git",
            },
        ).json()
        created = client.post(
            f"/admin/services/{service['id']}/revisions/import",
            json={
                "revision": "rev-1",
                "artifact_uri": artifact.as_uri(),
                "artifact_digest": digest,
            },
        )
        assert created.status_code == 201, created.text
        revisions = client.get(
            f"/admin/services/{service['id']}/revisions"
        ).json()

    assert artifact_store.published == [
        (artifact.as_uri(), digest)
    ]
    assert revisions[0]["artifact_uri"] == (
        f"s3://pyscripts/sha256/{digest}.zip"
    )


def test_manual_publish_builds_revision_from_git_head(tmp_path: Path) -> None:
    repository = tmp_path / "source"
    repository.mkdir()
    pyproject = (
        "[project]\n"
        'name = "git-service"\n'
        'version = "1.0.0"\n'
        'requires-python = ">=3.12,<3.13"\n'
        "dependencies = []\n"
        "\n[tool.pyscript]\n"
        "spec_version = 2\n"
        'runtime = "py312-test@latest"\n'
        'module = "service"\n'
    )
    (repository / "pyproject.toml").write_text(pyproject, encoding="utf-8")
    (repository / "service.py").write_text(
            "from sc_hook import IOType, String, hook\n"
            "@hook(io_types=[IOType.Rest])\n"
            "async def run(value: String) -> String: return value\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "init", "-q"], cwd=repository, check=True)
    subprocess.run(["git", "add", "."], cwd=repository, check=True)
    subprocess.run(
        [
            "git",
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-qm",
            "initial",
        ],
        cwd=repository,
        check=True,
    )
    revision = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=repository,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    branch = subprocess.run(
        ["git", "branch", "--show-current"],
        cwd=repository,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    app = create_app(
        Settings(
            database_url=SecretStr(
                f"sqlite+aiosqlite:///{tmp_path / 'git-sync.db'}"
            ),
            grpc_enabled=False,
            ray_use_label_selector=False,
            require_registered_runtime_profiles=False,
            actor_cache_root=tmp_path / "cache",
        )
    )

    with TestClient(app) as client:
        login_admin(client)
        # Keep real Git archive coverage without an external HTTP Git server.
        build_local_repository = app.state.git_artifact_builder.build

        def build_test_repository(git_url: str, git_branch: str | None = None):
            assert git_url == "https://example.invalid/source.git"
            return build_local_repository(str(repository), git_branch)

        app.state.git_artifact_builder.build = build_test_repository
        service = client.post(
            "/admin/services",
            json={
                "name": "git-service",
                "git_url": "https://example.invalid/source.git",
                "git_branch": branch,
            },
        ).json()
        assert service["git_branch"] == branch
        first = client.post(f"/admin/services/{service['id']}/revisions")
        assert first.status_code == 201, first.text
        body = first.json()
        assert body["revision"] == revision
        assert body["status"] == "ACTIVE"
        assert body["runtime_profile"] == "py312-test@latest"
        stored = client.get(
            f"/admin/services/{service['id']}/revisions"
        ).json()[0]
        assert stored["artifact_digest"]
        assert Path(stored["artifact_uri"].removeprefix("file://")).is_file()

        repeated = client.post(f"/admin/services/{service['id']}/revisions")
        assert repeated.status_code == 201
        assert repeated.json()["id"] == body["id"]


def test_http_extended_types_reach_hook_as_python_objects(tmp_path: Path) -> None:
    import base64
    import pyarrow as pa

    from pyscripts.interface_metadata import LocalArtifactInterfaceInspector
    from pyscripts.runtime.loader import EndpointDefinition, VersionedRuntime

    artifact = tmp_path / "extended.zip"
    with zipfile.ZipFile(artifact, "w") as archive:
        archive.writestr("pyproject.toml", '''
[project]
name = "extended"
version = "1.0.0"
requires-python = ">=3.12,<3.13"
[tool.pyscript]
spec_version = 2
runtime = "py312-test"
module = "service"
''')
        archive.writestr("service.py", '''
from datetime import date, datetime, timedelta
from typing import TypedDict
import pyarrow as pa
from sc_hook import ArrowTable, Bool, Bytes, Date, Datetime, DatetimeTz, IOType, hook

class Row(TypedDict):
    blob: Bytes
    day: Date
    time: Datetime
    zoned: DatetimeTz
    table: ArrowTable

@hook(io_types=[IOType.Rest])
async def echo(rows: list[Row], invalid_result: Bool) -> list[Row]:
    row = rows[0]
    assert row["blob"] == b"\\x00\\xff"
    assert type(row["day"]) is date and row["day"] == date(2024, 2, 29)
    assert type(row["time"]) is datetime and row["time"].tzinfo is None
    assert row["time"] == datetime.fromtimestamp(1720000000.123)
    assert type(row["zoned"]) is datetime
    assert row["zoned"].utcoffset() == timedelta(hours=8)
    assert isinstance(row["table"], pa.Table)
    assert row["table"].to_pydict() == {"value": [1, None, 3]}
    print("all five Python types received")
    if invalid_result:
        row["blob"] = "private-invalid-result"
    return rows
''')
    digest = hashlib.sha256(artifact.read_bytes()).hexdigest()
    app = create_app(
        Settings(
            database_url=SecretStr(f"sqlite+aiosqlite:///{tmp_path / 'extended.db'}"),
            grpc_enabled=False, ray_use_label_selector=False,
            require_registered_runtime_profiles=False,
        ),
        interface_inspector=LocalArtifactInterfaceInspector(),
    )
    runtime = VersionedRuntime(tmp_path / "runtime")
    executions = []

    class LocalScheduler:
        async def execute(self, target, request_id, params):
            executions.append(request_id)
            return await runtime.execute(
                target.service_name, target.revision, target.endpoint_id,
                {"request_id": str(request_id)}, params,
                artifact_uri=target.artifact_uri, artifact_digest=target.artifact_digest,
                endpoints=[EndpointDefinition.from_manifest(item) for item in target.endpoint_manifest],
                capture=True,
            )

    table = pa.table({"value": [1, None, 3]})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    row = {
        "blob": "AP8=", "day": {"year": 2024, "month": 2, "day": 29},
        "time": 1720000000123,
        "zoned": {"timestamp": 1720000000123, "offset_minutes": 480},
        "table": base64.b64encode(sink.getvalue().to_pybytes()).decode("ascii"),
    }
    with TestClient(app) as client:
        login_admin(client)
        service = client.post("/admin/services", json={
            "name": "extended", "git_url": "https://example.invalid/extended.git",
        }).json()
        published = client.post(f"/admin/services/{service['id']}/revisions/import", json={
            "revision": "extended-rev", "artifact_uri": artifact.as_uri(), "artifact_digest": digest,
        })
        assert published.status_code == 201, published.text
        token = client.post("/admin/api-tokens", json={"name": "extended"}).json()["token"]
        headers = {"Authorization": f"Bearer {token}"}
        app.state.profile_scheduler = LocalScheduler()
        path = "/v1/services/extended/echo"
        assert client.patch(
            f"/admin/services/{service['id']}/endpoints/echo/invocation-policy",
            json={"retention_count": 100},
        ).is_success

        for name, bad in (
            ("blob", "private-invalid-base64!"),
            ("day", {"year": 2023, "month": 2, "day": 29}),
            ("time", 2**63 - 1),
            ("zoned", {"timestamp": 0, "offset_minutes": 1440}),
            ("table", "c2VjcmV0"),
        ):
            rejected = client.post(path, json={
                "rows": [{**row, name: bad}], "invalid_result": False,
            }, headers=headers)
            assert rejected.status_code == 422, rejected.text
            assert rejected.json()["detail"][0]["loc"][:4] == ["body", "rows", 0, name]
            assert "private-invalid" not in rejected.text
        assert executions == []
        assert client.get("/admin/invocations").json() == []

        success = client.post(path, json={"rows": [row], "invalid_result": False}, headers=headers)
        assert success.status_code == 200, success.text
        result = success.json()
        assert result["status"] == "SUCCEEDED", result
        assert result["result"] == [row]
        assert result["logs"][0]["content"] == "all five Python types received\n"

        failed = client.post(path, json={"rows": [row], "invalid_result": True}, headers=headers)
        assert failed.status_code == 200, failed.text
        failure = failed.json()
        assert failure["status"] == "FAILED"
        assert failure["result"] is None
        assert "result.0.blob" in failure["error"]
        assert "private-invalid-result" not in failure["error"]
        assert failure["logs"][0]["content"] == "all five Python types received\n"
        records = {item["id"]: item for item in client.get("/admin/invocations").json()}
        assert records[result["request_id"]]["status"] == "SUCCEEDED"
        assert records[failure["request_id"]]["status"] == "FAILED"
