"""Local HTTPS test provider with discovery, PKCE and signed Authentik-like claims."""

from __future__ import annotations

import hashlib
import ipaddress
import json
import secrets
import ssl
import threading
import time
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlencode, urlsplit

import httpx
import jwt
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID


def _tls(root):
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "test-authentik")])
    key = rsa.generate_private_key(65537, 2048)
    now = datetime.now(UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(
            x509.SubjectAlternativeName(
                [x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]
            ),
            critical=False,
        )
        .sign(key, hashes.SHA256())
    )
    pem = root / "provider.pem"
    pem.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    private = root / "provider.key"
    private.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(pem, private)
    return context, pem


class Provider:
    def __init__(self):
        self.key = rsa.generate_private_key(65537, 2048)
        self.kid = "test-key"
        self.claims = {}
        self.codes = {}
        self.exchanges = 0
        self.metadata = {}
        self.lifetime = 3600
        self.userinfo_requests = 0
        self.userinfo_status = 200
        self.issue_refresh = True
        self.refresh_requests = []
        self.refresh_tokens = set()
        self.refresh_status = 200
        self.revocations = []
        self.revocation_status = 200
        self.last_bearer = None
        self.userinfo = {"sub": "account-42", "groups": ["pyscripts-admin"]}

    def issue_token(self, params):
        now = int(time.time())
        payload = {
            "sub": "account-42",
            "iss": self.issuer,
            "aud": "console",
            "iat": now,
            "exp": now + 300,
            "nonce": params["nonce"],
            "email": "alice@example.org",
            "preferred_username": "alice",
            "groups": ["pyscripts-admin"],
            **self.claims,
        }
        return jwt.encode(
            payload, self.key, algorithm="RS256", headers={"kid": self.kid}
        )


@contextmanager
def local_provider(root):
    provider = Provider()
    tls, pem = _tls(root)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def send_json(self, payload):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(payload).encode())

        def do_GET(self):
            path = urlsplit(self.path)
            if path.path == "/application/o/pyscripts/.well-known/openid-configuration":
                self.send_json(
                    {
                        "issuer": provider.issuer,
                        "authorization_endpoint": provider.base
                        + "/application/o/authorize/",
                        "token_endpoint": provider.base + "/application/o/token/",
                        "jwks_uri": provider.issuer + "jwks/",
                        "userinfo_endpoint": provider.base + "/application/o/userinfo/",
                        "revocation_endpoint": provider.base + "/application/o/revoke/",
                        **provider.metadata,
                    }
                )
            elif path.path == "/application/o/userinfo/":
                provider.last_bearer = self.headers["Authorization"]
                assert provider.last_bearer.startswith("Bearer not-for-the-browser")
                provider.userinfo_requests += 1
                if provider.userinfo_status == 200:
                    self.send_json(provider.userinfo)
                else:
                    self.send_error(provider.userinfo_status)
            elif path.path == "/application/o/pyscripts/jwks/":
                key = json.loads(
                    jwt.algorithms.RSAAlgorithm.to_jwk(provider.key.public_key())
                )
                self.send_json(
                    {
                        "keys": [
                            {**key, "kid": provider.kid, "use": "sig", "alg": "RS256"}
                        ]
                    }
                )
            elif path.path == "/application/o/authorize/":
                params = dict(httpx.QueryParams(path.query))
                assert params["client_id"] == "console"
                assert params["response_type"] == "code"
                assert params["scope"].split() == [
                    "openid",
                    "profile",
                    "email",
                    "offline_access",
                ]
                assert params["code_challenge_method"] == "S256"
                assert "code_verifier" not in params and "client_secret" not in params
                code = "test-oidc-code-" + secrets.token_urlsafe(16)
                provider.codes[code] = params
                self.send_response(302)
                query = urlencode(
                    {"code": code, "state": params["state"], "iss": provider.issuer}
                )
                self.send_header("Location", params["redirect_uri"] + "?" + query)
                self.end_headers()
            else:
                self.send_error(404)

        def do_POST(self):
            body = {
                k: v[0]
                for k, v in parse_qs(
                    self.rfile.read(int(self.headers["Content-Length"])).decode()
                ).items()
            }
            assert (
                body["client_id"] == "console"
                and body["client_secret"] == "issuer-secret"
            )
            if self.path == "/application/o/revoke/":
                provider.revocations.append((body["token_type_hint"], body["token"]))
                if provider.revocation_status != 200:
                    self.send_error(provider.revocation_status)
                    return
                provider.refresh_tokens.discard(body["token"])
                self.send_json({})
                return
            assert self.path == "/application/o/token/"
            if body["grant_type"] == "refresh_token":
                old = body["refresh_token"]
                provider.refresh_requests.append(old)
                if provider.refresh_status != 200:
                    self.send_error(provider.refresh_status)
                    return
                if old not in provider.refresh_tokens:
                    self.send_error(400)
                    return
                provider.refresh_tokens.remove(old)
                rotated = "refresh-rotated-" + str(len(provider.refresh_requests))
                provider.refresh_tokens.add(rotated)
                self.send_json(
                    {
                        "access_token": "not-for-the-browser-" + rotated,
                        "token_type": "Bearer",
                        "expires_in": provider.lifetime,
                        **(
                            {"refresh_token": rotated} if provider.issue_refresh else {}
                        ),
                    }
                )
                return
            assert body["grant_type"] == "authorization_code"
            params = provider.codes.pop(body["code"], None)
            if params is None:
                self.send_error(400)
                return
            assert params["redirect_uri"] == body["redirect_uri"]
            digest = hashlib.sha256(body["code_verifier"].encode()).digest()
            assert (
                jwt.utils.base64url_encode(digest).decode() == params["code_challenge"]
            )
            provider.exchanges += 1
            refresh = "refresh-initial-" + str(provider.exchanges)
            if provider.issue_refresh:
                provider.refresh_tokens.add(refresh)
            self.send_json(
                {
                    "id_token": provider.issue_token(params),
                    "token_type": "Bearer",
                    "access_token": "not-for-the-browser",
                    "expires_in": provider.lifetime,
                    **({"refresh_token": refresh} if provider.issue_refresh else {}),
                }
            )

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        server.socket = tls.wrap_socket(server.socket, server_side=True)
        provider.base = f"https://127.0.0.1:{server.server_port}"
        provider.issuer = provider.base + "/application/o/pyscripts/"
        provider.env = {
            "PYSCRIPTS_OIDC_ISSUER": provider.issuer,
            "PYSCRIPTS_OIDC_CLIENT_ID": "console",
            "PYSCRIPTS_OIDC_CLIENT_SECRET": "issuer-secret",
            "PYSCRIPTS_OIDC_ADMIN_GROUP": "pyscripts-admin",
            "PYSCRIPTS_PUBLIC_BASE_URL": "http://testserver",
            "SSL_CERT_FILE": str(pem),
            "NO_PROXY": "127.0.0.1,localhost,testserver",
        }
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield provider
        finally:
            server.shutdown()
            thread.join()


def callback_url(start):
    assert start.status_code == 303, start.text
    redirect = start.headers["location"]
    assert urlsplit(redirect).hostname == "127.0.0.1", redirect
    login = httpx.get(redirect, follow_redirects=False)
    assert login.status_code == 302
    callback = httpx.URL(login.headers["location"])
    assert callback.scheme == start.request.url.scheme
    assert callback.netloc == start.request.url.netloc
    return str(callback)


def login_admin(client):
    start = client.get("/auth/oidc/login", follow_redirects=False)
    result = client.get(callback_url(start), follow_redirects=False)
    assert result.status_code == 303 and result.headers["location"] == "/", (
        result.headers
    )
    assert client.get("/auth/session").json()["username"] == "alice"
