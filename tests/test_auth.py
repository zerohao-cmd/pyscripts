from __future__ import annotations

import asyncio
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi.testclient import TestClient
from oidc_provider import callback_url, login_admin
from pydantic import SecretStr

from pyscripts import oidc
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
    assert args["scope"] == ["openid profile email offline_access"]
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
        {"userinfo_endpoint": "https://other.example/userinfo"},
        {"userinfo_endpoint": None},
        {"revocation_endpoint": "https://other.example/revoke"},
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


def due(tmp_path):
    with sqlite3.connect(tmp_path / "auth.db") as db:
        db.execute("update admin_sessions set recheck_at='2000-01-01 00:00:00'")


def test_generated_key_and_encrypted_credentials_survive_restart(
    tmp_path, oidc_server, platform_config, monkeypatch
):
    for k in (
        "admin_session_secret",
        "admin_session_ttl_seconds",
        "admin_cookie_name",
        "admin_cookie_secure",
    ):
        assert k not in Settings.model_fields
        monkeypatch.setitem(platform_config, "PYSCRIPTS_" + k.upper(), "obsolete")
    with TestClient(create_app(settings(tmp_path))) as client:
        login_admin(client)
        token = client.cookies["pyscripts_admin_session"]
    with sqlite3.connect(tmp_path / "auth.db") as db:
        [(key,)] = db.execute("select secret from web_session_keys")
        assert len(key) == 32
        [(payload, duration, delay)] = db.execute(
            "select oidc_credentials, unixepoch(expires_at)-unixepoch('now'), "
            "unixepoch(recheck_at)-unixepoch('now') from admin_sessions"
        )
        assert b"not-for-the-browser" not in payload and token.encode() not in payload
        assert 28790 <= duration <= 28800 and 290 <= delay <= 300
    due(tmp_path)
    before = oidc_server.userinfo_requests
    with TestClient(create_app(settings(tmp_path, auto_create_schema=False))) as client:
        client.cookies.set("pyscripts_admin_session", token)
        assert client.get("/auth/session").status_code == 200
        assert oidc_server.userinfo_requests == before + 1
    with sqlite3.connect(tmp_path / "auth.db") as db:
        assert db.execute("select secret from web_session_keys").fetchall() == [(key,)]


@pytest.mark.parametrize(
    "claims",
    [
        {"sub": "account-42", "groups": []},
        {"sub": "account-42", "groups": "pyscripts-admin"},
        {"sub": "account-42"},
        {"sub": "wrong-subject", "groups": ["pyscripts-admin"]},
    ],
)
def test_userinfo_revocation_protects_admin_writes_and_session(
    client, tmp_path, oidc_server, monkeypatch, claims
):
    login_admin(client)
    token = client.cookies["pyscripts_admin_session"]
    before = oidc_server.userinfo_requests
    monkeypatch.setattr(oidc_server, "userinfo", claims)
    assert client.get("/admin/services").is_success
    assert oidc_server.userinfo_requests == before
    due(tmp_path)
    assert client.post("/admin/api-tokens", json={"name": "blocked"}).status_code == 401
    assert oidc_server.userinfo_requests == before + 1
    assert "pyscripts_admin_session" not in client.cookies
    with sqlite3.connect(tmp_path / "auth.db") as db:
        assert not db.execute("select 1 from admin_sessions").fetchall()
        assert not db.execute("select 1 from api_access_tokens").fetchall()
    client.cookies.set("pyscripts_admin_session", token)
    assert client.get("/auth/session").status_code == 401


def test_concurrent_checks_do_not_extend_session(client, tmp_path, oidc_server):
    login_admin(client)
    before = oidc_server.userinfo_requests
    expiry = client.get("/auth/session").json()["expires_at"]
    due(tmp_path)
    with ThreadPoolExecutor(max_workers=5) as workers:
        results = list(workers.map(lambda _: client.get("/auth/session"), range(5)))
    assert all(r.json()["expires_at"] == expiry for r in results)
    assert oidc_server.userinfo_requests == before + 1


def test_temporary_outage_blocks_access_until_recheck_succeeds(
    client, tmp_path, oidc_server, monkeypatch
):
    login_admin(client)
    due(tmp_path)
    monkeypatch.setattr(oidc_server, "userinfo_status", 503)
    assert client.get("/auth/session").status_code == 503
    assert client.get("/admin/services").status_code == 503
    assert client.get("/v1/catalog").is_success
    monkeypatch.setattr(oidc_server, "userinfo_status", 200)
    assert client.get("/admin/services").is_success
    due(tmp_path)
    monkeypatch.setattr(oidc_server, "userinfo_status", 401)
    assert client.get("/auth/session").status_code == 401
    assert client.get("/admin/services").status_code == 401


def test_upgrade_discards_only_legacy_sessions_and_is_idempotent(tmp_path):
    with sqlite3.connect(tmp_path / "auth.db") as db:
        db.execute(
            "create table admin_sessions (token_hash text primary key, "
            "user_id text, expires_at datetime)"
        )
        db.execute("insert into admin_sessions values ('old', 'old', '2050-01-01')")
    with TestClient(create_app(settings(tmp_path))) as client:
        login_admin(client)
        token = client.cookies["pyscripts_admin_session"]
    with TestClient(create_app(settings(tmp_path))) as client:
        client.cookies.set("pyscripts_admin_session", token)
        assert client.get("/auth/session").is_success
        with sqlite3.connect(tmp_path / "auth.db") as db:
            [(digest,)] = db.execute("select token_hash from admin_sessions")
            assert digest != "old"
            db.execute("update admin_sessions set oidc_credentials=x'00'")
        due(tmp_path)
        assert client.get("/auth/session").status_code == 401


def test_https_enables_secure_cookie(tmp_path):
    with TestClient(
        create_app(settings(tmp_path, public_base_url="https://testserver")),
        base_url="https://testserver",
    ) as client:
        login_admin(client)
        assert all(c.secure for c in client.cookies.jar)


def test_short_access_token_triggers_early_check_and_cannot_be_reused(
    client, tmp_path, oidc_server, monkeypatch
):
    monkeypatch.setattr(oidc_server, "lifetime", 90)
    monkeypatch.setattr(oidc_server, "issue_refresh", False)
    login_admin(client)
    with sqlite3.connect(tmp_path / "auth.db") as db:
        [(delay,)] = db.execute(
            "select unixepoch(recheck_at)-unixepoch('now') from admin_sessions"
        )
    assert 80 <= delay <= 90
    due(tmp_path)
    # Advance only the provider client's expiry clock.
    monkeypatch.setattr(oidc, "time", SimpleNamespace(time=lambda: time.time() + 100))
    before = oidc_server.userinfo_requests
    assert client.get("/admin/services").status_code == 401
    assert oidc_server.userinfo_requests == before


def test_logout_wins_over_inflight_permission_check(client, tmp_path, monkeypatch):
    login_admin(client)
    due(tmp_path)
    started, release = threading.Event(), threading.Event()

    async def check(*args):
        started.set()
        assert await asyncio.to_thread(release.wait, 5)

    monkeypatch.setattr(client.app.state.admin_auth.provider, "recheck", check)
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(client.get, "/auth/session")
        try:
            assert started.wait(5)
            assert client.post("/auth/logout").is_success
        finally:
            release.set()
        assert pending.result().status_code == 401
    with sqlite3.connect(tmp_path / "auth.db") as db:
        assert db.execute("select count(*) from admin_sessions").fetchone() == (0,)


def force_refresh(tmp_path, monkeypatch, seconds=3550):
    due(tmp_path)
    monkeypatch.setattr(
        oidc,
        "time",
        SimpleNamespace(time=lambda: time.time() + seconds, monotonic=time.monotonic),
    )


def test_rotating_refresh_is_encrypted_serialized_and_survives_restart(
    tmp_path, oidc_server, monkeypatch
):
    before = len(oidc_server.refresh_requests)
    with TestClient(create_app(settings(tmp_path))) as client:
        login_admin(client)
        first = "refresh-initial-" + str(oidc_server.exchanges)
        cookie = client.cookies["pyscripts_admin_session"]
        expiry = client.get("/auth/session").json()["expires_at"]
        force_refresh(tmp_path, monkeypatch)
        with ThreadPoolExecutor(max_workers=5) as pool:
            responses = list(pool.map(lambda _: client.get("/auth/session"), range(5)))
        rotated = "refresh-rotated-" + str(before + 1)
        assert oidc_server.refresh_requests[before:] == [first]
        assert first not in oidc_server.refresh_tokens
        assert oidc_server.last_bearer == "Bearer not-for-the-browser-" + rotated
        for response in responses:
            assert response.json()["expires_at"] == expiry
            assert rotated not in response.text and "set-cookie" not in response.headers
        with sqlite3.connect(tmp_path / "auth.db") as db:
            [(blob,)] = db.execute("select oidc_credentials from admin_sessions")
            assert rotated.encode() not in blob
    with TestClient(create_app(settings(tmp_path))) as client:
        client.cookies.set("pyscripts_admin_session", cookie)
        force_refresh(tmp_path, monkeypatch, seconds=7300)
        assert client.get("/admin/services").is_success
        assert oidc_server.refresh_requests[before:] == [first, rotated]
        assert client.get("/auth/session").json()["expires_at"] == expiry
        last = "refresh-rotated-" + str(before + 2)
        assert client.post("/auth/logout").status_code == 204
        assert oidc_server.revocations[-2:] == [
            ("refresh_token", last),
            ("access_token", "not-for-the-browser-" + last),
        ]
        assert last not in oidc_server.refresh_tokens


def test_refresh_persisted_before_userinfo_outage(
    client, tmp_path, oidc_server, monkeypatch
):
    login_admin(client)
    before = len(oidc_server.refresh_requests)
    force_refresh(tmp_path, monkeypatch)
    monkeypatch.setattr(oidc_server, "userinfo_status", 503)
    assert client.get("/admin/services").status_code == 503
    assert client.get("/auth/session").status_code == 503
    monkeypatch.setattr(oidc_server, "userinfo_status", 200)
    assert client.get("/auth/session").is_success
    assert len(oidc_server.refresh_requests) == before + 1
    assert oidc_server.last_bearer.endswith("refresh-rotated-" + str(before + 1))


def test_refresh_outage_blocks_then_retries(client, tmp_path, oidc_server, monkeypatch):
    login_admin(client)
    force_refresh(tmp_path, monkeypatch)
    monkeypatch.setattr(oidc_server, "refresh_status", 503)
    assert client.get("/admin/services").status_code == 503
    monkeypatch.setattr(oidc_server, "refresh_status", 200)
    assert client.get("/admin/services").is_success
    assert oidc_server.refresh_requests[-1] == oidc_server.refresh_requests[-2]


@pytest.mark.parametrize(
    "reason", ["invalid_grant", "missing_rotation", "removed", "wrong_sub"]
)
def test_refresh_does_not_bypass_permission_checks(
    client, tmp_path, oidc_server, monkeypatch, reason
):
    login_admin(client)
    force_refresh(tmp_path, monkeypatch, seconds=3610)
    if reason == "invalid_grant":
        monkeypatch.setattr(oidc_server, "refresh_status", 400)
    elif reason == "missing_rotation":
        monkeypatch.setattr(oidc_server, "issue_refresh", False)
    elif reason == "removed":
        monkeypatch.setattr(
            oidc_server, "userinfo", {"sub": "account-42", "groups": []}
        )
    else:
        monkeypatch.setattr(
            oidc_server, "userinfo", {"sub": "changed", "groups": ["pyscripts-admin"]}
        )
    assert client.post("/admin/api-tokens", json={"name": "denied"}).status_code == 401
    assert "pyscripts_admin_session" not in client.cookies
    with sqlite3.connect(tmp_path / "auth.db") as db:
        assert not db.execute("select 1 from admin_sessions").fetchall()
        assert not db.execute("select 1 from api_access_tokens").fetchall()


def test_refresh_cannot_extend_expired_session(
    client, tmp_path, oidc_server, monkeypatch
):
    login_admin(client)
    force_refresh(tmp_path, monkeypatch)
    before = len(oidc_server.refresh_requests)
    with sqlite3.connect(tmp_path / "auth.db") as db:
        db.execute("update admin_sessions set expires_at='2000-01-01 00:00:00'")
    assert client.get("/auth/session").status_code == 401
    assert len(oidc_server.refresh_requests) == before


def test_provider_outage_cannot_prevent_logout(client, oidc_server, monkeypatch):
    login_admin(client)
    cookie = client.cookies["pyscripts_admin_session"]
    monkeypatch.setattr(oidc_server, "revocation_status", 503)
    assert client.post("/auth/logout").status_code == 204
    client.cookies.set("pyscripts_admin_session", cookie)
    assert client.get("/admin/services").status_code == 401
