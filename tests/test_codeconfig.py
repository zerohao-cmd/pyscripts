from __future__ import annotations

import os
from pathlib import Path

import httpx
import pytest
from pydantic import ValidationError

from pyscripts.codeconfig import CodeConfigError
from pyscripts.config import Settings


def test_remote_source_reuses_types_without_local_passwords(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CONFIG_BASE_URL", "https://config.example")
    monkeypatch.setenv("CONFIG_TOKEN", "cfg_test-only")
    bootstrap = tmp_path / ".env"
    bootstrap.write_text(
        "CONFIG_TOKEN='cfg_stale'\n"
        "PYSCRIPTS_DATABASE_URL=must-not-override\n"
        "PYSCRIPTS_GRPC_PORT=1234\n"
    )
    monkeypatch.setenv("PYSCRIPTS_DATABASE_PASSWORD", "stale")
    monkeypatch.setenv("PYSCRIPTS_ACTOR_MAX_IO", "invalid")
    monkeypatch.delenv("PYSCRIPTS_GRPC_PORT", raising=False)
    calls = []

    def get(url, **kwargs):
        calls.append(url)
        assert kwargs["headers"]["Authorization"] == "Bearer cfg_test-only"
        assert kwargs["follow_redirects"] is False
        return httpx.Response(
            200,
            json={
                "PYSCRIPTS_DATABASE_PASSWORD": "new#secret$literal",
                "PYSCRIPTS_GRPC_PORT": "45678",
                "PYSCRIPTS_GRPC_ENABLED": "false",
                "PYSCRIPTS_PRIVATE_PIP_EXTRA_INDEX_URLS": '["https://pypi.invalid/simple"]',
                "PYSCRIPTS_PRIVATE_PIP_TRUSTED_HOSTS": '["example.org"]',
                "PYSCRIPTS_RAY_NODE_LABEL_KEY": "old-label",
                "PYSCRIPTS_CONTRACT_CACHE_ROOT": "/tmp/config-test",
                "PYSCRIPTS_ACTOR_NUM_CPUS": "0.25",
                "pyscripts_actor_max_io": "200",
                "CONFIG_TOKEN": "ignore",
                "PATH": "/ignored",
            },
        )

    monkeypatch.setattr(httpx, "get", get)
    settings = Settings()
    assert calls == ["https://config.example/api/v1/config"]
    assert settings.database_url is None
    assert settings.sqlalchemy_url.password == "new#secret$literal"
    assert settings.grpc_port == 45678 and not settings.grpc_enabled
    assert settings.actor_num_cpus == 0.25
    assert settings.actor_max_io == 100
    assert settings.oidc_issuer is None
    assert settings.ray_worker_pool_label_key == "old-label"
    assert settings.contract_cache_root == Path("/tmp/config-test")
    assert settings.private_pip_trusted_hosts == ["example.org"]
    assert (
        settings.private_pip_extra_index_urls[0].get_secret_value()
        == "https://pypi.invalid/simple"
    )
    assert "cfg_test-only" not in repr(settings.model_dump())
    assert "new#secret" not in repr(settings)
    assert "PYSCRIPTS_GRPC_PORT" not in os.environ
    assert os.environ["PYSCRIPTS_DATABASE_PASSWORD"] == "stale"


def test_dotenv_cannot_redirect_process_token(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CONFIG_BASE_URL", "https://config.example")
    dotenv = tmp_path / ".env"
    dotenv.write_text("CONFIG_BASE_URL=https://wrong.example\nCONFIG_TOKEN=cfg_wrong")
    monkeypatch.setenv("CONFIG_TOKEN", "cfg_process")

    def fetch(url, **kwargs):
        assert url == "https://config.example/api/v1/config"
        assert kwargs["headers"]["Authorization"] == "Bearer cfg_process"
        return httpx.Response(
            200, json={"PYSCRIPTS_DATABASE_URL": "sqlite+aiosqlite:///"}
        )

    monkeypatch.setattr(httpx, "get", fetch)
    assert Settings().sqlalchemy_url == "sqlite+aiosqlite:///"


@pytest.mark.parametrize(
    ("token", "origin"),
    [
        ("ai_not-an-application-token", "https://config.example"),
        ("", "https://config.example"),
        ("cfg_test", "http://config.example"),
        ("cfg_test", "https://user:secret@config.example"),
        ("cfg_test", "https://config.example/config?secret"),
    ],
)
def test_refuse_invalid_bootstrap(monkeypatch, token, origin):
    monkeypatch.setattr(
        httpx, "get", lambda *_a, **_k: pytest.fail("unexpected request")
    )
    monkeypatch.setenv("CONFIG_TOKEN", token)
    monkeypatch.setenv("CONFIG_BASE_URL", origin)
    with pytest.raises(CodeConfigError) as exc:
        Settings()
    assert "secret" not in str(exc.value)
    assert not token or token not in str(exc.value)


@pytest.mark.parametrize(
    "result",
    [
        httpx.Response(302, headers={"location": "https://other.example/"}),
        httpx.Response(401, text="response-secret"),
        httpx.Response(403),
        httpx.Response(503),
        httpx.Response(200, text="response-secret"),
        httpx.Response(200, json=["x"]),
        httpx.Response(200, json={"PYSCRIPTS_GRPC_PORT": 50051}),
        httpx.Response(200, json={}),
        httpx.Response(200, json={"OTHER": "irrelevant"}),
        httpx.Response(200, json={"PYSCRIPTS_UNKNOWN": "irrelevant"}),
        httpx.ReadTimeout("response-secret"),
    ],
)
def test_no_fallback_or_error_leaks_on_remote_failure(monkeypatch, result):
    def fetch(*args, **kwargs):
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setenv("CONFIG_TOKEN", "cfg_do-not-log")
    monkeypatch.setenv("PYSCRIPTS_DATABASE_PASSWORD", "local-password")
    monkeypatch.setattr(httpx, "get", fetch)
    with pytest.raises(CodeConfigError) as exc:
        Settings()
    for secret in ("cfg_do-not-log", "response-secret", "local-password"):
        assert secret not in str(exc.value)


def test_type_errors_do_not_log_values(monkeypatch):
    monkeypatch.setenv("CONFIG_TOKEN", "cfg_test")
    monkeypatch.setattr(
        httpx,
        "get",
        lambda *_a, **_kw: httpx.Response(
            200, json={"PYSCRIPTS_GRPC_PORT": "sensitive-value"}
        ),
    )
    with pytest.raises(ValidationError) as exc:
        Settings()
    assert "grpc_port" in str(exc.value)
    assert "sensitive-value" not in str(exc.value)


def test_reference_matches_platform_fields():
    guide = (Path(__file__).resolve().parents[1] / "deploy/CODECONFIG.md").read_text()
    table = guide.split("## PostgreSQL", 1)[1]
    keys = [
        line.split("`")[1]
        for line in table.splitlines()
        if line.startswith("| `PYSCRIPTS_")
    ]
    assert sorted(keys) == sorted(
        "PYSCRIPTS_" + name.upper() for name in Settings.model_fields
    )


def test_kubernetes_injects_both_keys_into_each_gateway_container():
    import yaml

    base = Path(__file__).resolve().parents[1] / "deploy/k8s/base"
    deployment = (base / "control-plane.yaml").read_text()
    assert ".env" not in deployment
    assert "secretGenerator" not in yaml.safe_load(
        (base / "kustomization.yaml").read_text()
    )
    spec = yaml.safe_load(deployment)["spec"]["template"]["spec"]
    for container in spec["initContainers"] + spec["containers"]:
        env = {entry["name"]: entry for entry in container["env"]}
        for key in ("CONFIG_BASE_URL", "CONFIG_TOKEN"):
            assert env[key]["valueFrom"]["secretKeyRef"] == {
                "name": "pyscripts-codeconfig",
                "key": key,
            }
