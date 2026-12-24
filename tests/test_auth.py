from __future__ import annotations

import sqlite3
import time
from dataclasses import replace
from urllib.parse import parse_qs, urlsplit

import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi.testclient import TestClient
from oidc_provider import callback_url, login_admin
from pydantic import SecretStr

from pyscripts.api import create_app
from pyscripts.config import Settings


def settings(tmp_path, **options):
    return Settings(
        database_url=SecretStr(f"sqlite+aiosqlite:///{tmp_path / 'auth.db'}"),
        grpc_enabled=False,
        ray_use_label_selector=False,
        **options,
    )


@pytest.fixture
def client(tmp_path):
    with TestClient(create_app(settings(tmp_path))) as browser:
        yield browser


def start(client):
    return client.get("/auth/oidc/login", follow_redirects=False)


def finish(client, path):
    result = client.get(path, follow_redirects=False)
    assert result.status_code == 303
    assert result.headers["cache-control"] == "no-store"
    assert result.headers["referrer-policy"] == "no-referrer"
    return result


def test_oidc_only_session_and_logout(client, oidc_server, tmp_path):
    assert client.get("/auth/providers").json() == {"name": "Authentik", "oidc": True}
    assert client.get("/auth/session").status_code == 401
    assert (
        client.get(
            "/admin/services", headers={"X-Authentik-Username": "alice"}
        ).status_code
        == 401
    )
    assert not {"/auth/login", "/admin/password"} & client.app.openapi()["paths"].keys()
    first = start(client)
    auth_url = urlsplit(first.headers["location"])
    assert auth_url.scheme == "https"
    args = parse_qs(auth_url.query)
    assert args["redirect_uri"] == ["http://testserver/auth/oidc/callback"]
    cookie = first.headers["set-cookie"].lower()
    assert "httponly" in cookie and "samesite=lax" in cookie and "secure" not in cookie
    browser = client.cookies["pyscripts_admin_session_oidc"]
    path = callback_url(first)
    response = finish(client, path)
    assert response.headers["location"] == "/"
    cookie = response.headers["set-cookie"].lower()
    assert (
        "samesite=strict" in cookie and "httponly" in cookie and "secure" not in cookie
    )
    assert "pyscripts_admin_session_oidc" not in client.cookies
    token = client.cookies["pyscripts_admin_session"]
    session = client.get("/auth/session").json()
    assert session["username"] == "alice" and session["email"] == "alice@example.org"
    assert not {"id_token", "access_token", "refresh_token"} & session.keys()
    assert "issuer-secret" not in cookie and "not-for-the-browser" not in cookie
    assert client.get("/admin/services").is_success
    assert (
        client.post(
            "/auth/logout", headers={"Origin": "https://other.example"}
        ).status_code
        == 403
    )
    with sqlite3.connect(tmp_path / "auth.db") as db:
        assert db.execute(
            "select issuer,subject,username from admin_users"
        ).fetchone() == (oidc_server.issuer, "account-42", "alice")
        assert (
            db.execute("select token_hash from admin_sessions").fetchone()[0] != token
        )
        assert not db.execute(
            "select 1 from sqlite_master where name='admin_credentials'"
        ).fetchall()
    assert client.post("/auth/logout").status_code == 204
    assert not client.cookies
    client.cookies.set("pyscripts_admin_session", token)
    assert client.get("/admin/services").status_code == 401
    client.cookies.clear()
    client.cookies.set("pyscripts_admin_session_oidc", browser)
    assert finish(client, path).headers["location"] == "/?login_error=invalid"
    assert client.get("/auth/session").status_code == 401


def test_user_identity_persists_through_rename_and_key_rotation(
    client, oidc_server, monkeypatch
):
    login_admin(client)
    user = client.get("/auth/session").json()
    assert client.post("/auth/logout").is_success
    monkeypatch.setattr(oidc_server, "key", rsa.generate_private_key(65537, 2048))
    monkeypatch.setattr(oidc_server, "kid", "new-key")
    monkeypatch.setattr(oidc_server, "claims", {"preferred_username": "alice2"})
    assert finish(client, callback_url(start(client))).headers["location"] == "/"
    renamed = client.get("/auth/session").json()
    assert renamed["user_id"] == user["user_id"] and renamed["username"] == "alice2"
    monkeypatch.setattr(oidc_server, "claims", {"sub": "other-user"})
    login_admin(client)
    assert client.get("/auth/session").json()["user_id"] != user["user_id"]


def test_login_requires_matching_browser_state_and_fresh_flow(client, oidc_server):
    before = oidc_server.exchanges
    url = callback_url(start(client))
    client.cookies.clear()
    assert finish(client, url).headers["location"] == "/?login_error=invalid"
    url = callback_url(start(client))
    assert (
        finish(client, url.replace("state=", "state=bad")).headers["location"]
        == "/?login_error=invalid"
    )
    url = callback_url(start(client))
    assert (
        finish(client, url + "&code=duplicate").headers["location"]
        == "/?login_error=invalid"
    )
    url = callback_url(start(client))
    browser = client.cookies["pyscripts_admin_session_oidc"]
    pending = client.app.state.admin_auth.provider.pending
    pending[browser] = replace(pending[browser], expires=time.monotonic() - 1)
    assert finish(client, url).headers["location"] == "/?login_error=invalid"
    assert client.get("/auth/session").status_code == 401
    assert oidc_server.exchanges == before


@pytest.mark.parametrize(
    ("claims", "reason"),
    [
        ({"nonce": "another"}, "invalid"),
        ({"iss": "https://other-issuer/"}, "invalid"),
        ({"sub": ""}, "invalid"),
        ({"aud": "other-client"}, "invalid"),
        ({"aud": ["console", "other-client"]}, "invalid"),
        ({"azp": "other-client"}, "invalid"),
        ({"exp": 1}, "invalid"),
        ({"groups": []}, "denied"),
        ({"groups": None}, "denied"),
        ({"groups": "pyscripts-admin"}, "denied"),
        ({"groups": ["pyscripts-admin-other"]}, "denied"),
    ],
)
def test_admin_rejects_untrusted_identity(
    client, oidc_server, monkeypatch, claims, reason
):
    monkeypatch.setattr(oidc_server, "claims", claims)
    response = finish(client, callback_url(start(client)))
    assert response.headers["location"] == f"/?login_error={reason}"
    assert client.get("/admin/services").status_code == 401
    assert "pyscripts_admin_session" not in client.cookies


def test_bad_signature_rejected(client, oidc_server, monkeypatch):
    sign = oidc_server.issue_token

    def invalid(params):
        token = sign(params)
        header, claims, signature = token.split(".")
        replacement = "B" if signature[0] == "A" else "A"
        return ".".join((header, claims, replacement + signature[1:]))

    monkeypatch.setattr(oidc_server, "issue_token", invalid)
    assert (
        finish(client, callback_url(start(client))).headers["location"]
        == "/?login_error=invalid"
    )
    assert client.get("/auth/session").status_code == 401


@pytest.mark.parametrize(
    "metadata",
    [
        {"issuer": "https://other.example/"},
        {"token_endpoint": "https://other.example/token"},
        {"authorization_endpoint": "http://other.example/authorize"},
    ],
)
def test_rejects_misconfigured_discovery(client, oidc_server, monkeypatch, metadata):
    monkeypatch.setattr(oidc_server, "metadata", metadata)
    assert start(client).headers["location"] == "/?login_error=provider"
    assert not client.cookies


def test_no_password_fallback_even_with_old_database(tmp_path, monkeypatch):
    monkeypatch.setenv("PYSCRIPTS_ADMIN_PASSWORD", "legacy-password")
    with sqlite3.connect(tmp_path / "auth.db") as db:
        db.execute("create table admin_credentials(username text, password_hash text)")
        db.execute("insert into admin_credentials values ('admin','legacy')")
    with TestClient(create_app(settings(tmp_path, oidc_client_secret=None))) as client:
        assert client.get("/auth/providers").json()["oidc"] is False
        assert start(client).status_code == 503
        assert (
            client.post("/auth/login", json={"password": "legacy-password"}).status_code
            != 200
        )
        assert client.get("/admin/services").status_code == 503
        assert client.get("/health/ready").is_success
        assert client.get("/v1/catalog").is_success


def test_admin_cookie_expiry_and_policy_change(tmp_path):
    with TestClient(create_app(settings(tmp_path))) as client:
        login_admin(client)
        token = client.cookies["pyscripts_admin_session"]
    with TestClient(
        create_app(settings(tmp_path, oidc_admin_group="other-group"))
    ) as client:
        client.cookies.set("pyscripts_admin_session", token)
        assert client.get("/auth/session").status_code == 401
    with TestClient(create_app(settings(tmp_path))) as client:
        client.cookies.set("pyscripts_admin_session", token)
        assert client.get("/auth/session").is_success
        with sqlite3.connect(tmp_path / "auth.db") as db:
            db.execute("update admin_sessions set expires_at='2020-01-01 12:00:00'")
        assert client.get("/auth/session").status_code == 401
