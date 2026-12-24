"""Authentik authorization code flow. Provider credentials stay on the gateway."""

from __future__ import annotations

import base64
import hashlib
import logging
import secrets
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlencode, urlsplit

import httpx
import jwt

from pyscripts.config import Settings

logger = logging.getLogger(__name__)

LOGIN_TTL = 300
REFRESH_AHEAD = 90
CALLBACK_PATH = "/auth/oidc/callback"


class InvalidLogin(ValueError):
    """Invalid provider response, token or browser binding."""


class AccessDenied(Exception):
    """A valid identity lacks the configured administrator group."""


@dataclass(frozen=True, slots=True, repr=False)
class Login:
    token_endpoint: str
    jwks_uri: str
    userinfo_endpoint: str
    revocation_endpoint: str
    state: str = field(default_factory=lambda: secrets.token_urlsafe(32))
    nonce: str = field(default_factory=lambda: secrets.token_urlsafe(32))
    verifier: str = field(default_factory=lambda: secrets.token_urlsafe(64))
    expires: float = field(default_factory=lambda: time.monotonic() + LOGIN_TTL)


@dataclass(frozen=True, slots=True)
class Identity:
    subject: str
    username: str
    email: str | None


@dataclass(frozen=True, slots=True, repr=False)
class Credentials:
    userinfo_endpoint: str
    access_token: str
    expires_at: int | None

    # Older encrypted sessions may only have an access token.
    token_endpoint: str | None = None
    revocation_endpoint: str | None = None
    refresh_token: str | None = None
    refresh_at: int | None = None

    @classmethod
    def from_tokens(
        cls, source: Login | Credentials, tokens: dict[str, Any]
    ) -> Credentials:
        access = _string(tokens.get("access_token"), 128 * 1024)
        if (
            not access.isascii()
            or _string(tokens.get("token_type")).lower() != "bearer"
        ):
            raise InvalidLogin()
        refresh = tokens.get("refresh_token")
        if refresh is not None:
            refresh = _string(refresh, 128 * 1024)
        if isinstance(source, Credentials) and (
            not refresh or refresh == source.refresh_token
        ):
            # This provider is configured for single-use refresh tokens.
            raise InvalidLogin()
        lifetime = tokens.get("expires_in")
        if type(lifetime) is not int or not 0 < lifetime <= 2**31:
            raise InvalidLogin()
        expires = int(time.time()) + lifetime
        return cls(
            userinfo_endpoint=source.userinfo_endpoint,
            access_token=access,
            expires_at=expires,
            token_endpoint=source.token_endpoint,
            revocation_endpoint=source.revocation_endpoint,
            refresh_token=refresh,
            refresh_at=expires - min(REFRESH_AHEAD, lifetime // 4) if refresh else None,
        )

    @property
    def refresh_due(self) -> bool:
        return self.refresh_at is not None and self.refresh_at <= time.time()

    def next_check(self, now: datetime, interval: timedelta) -> datetime:
        due = self.refresh_at or self.expires_at
        if due is None:
            return now + interval
        return min(now + interval, datetime.fromtimestamp(due, UTC))


def _string(value: object, limit: int = 2048) -> str:
    if (
        not isinstance(value, str)
        or not value.strip()
        or len(value) > limit
        or not value.isprintable()
    ):
        raise InvalidLogin()
    return value


def _origin(url: str, *, https_only: bool = True) -> str:
    parsed = urlsplit(_string(url))
    if (
        not parsed.hostname
        or parsed.username is not None
        or parsed.fragment
        or parsed.query
        or "\\" in url
        or parsed.port == 0
        or parsed.scheme not in ({"https"} if https_only else {"http", "https"})
    ):
        raise InvalidLogin()
    return f"{parsed.scheme}://{parsed.netloc}"


def _json(response: httpx.Response) -> dict[str, Any]:
    response.raise_for_status()
    value = response.json()
    if not isinstance(value, dict):
        raise InvalidLogin()
    return value


class Authentik:
    def __init__(self, settings: Settings):
        self.issuer = settings.oidc_issuer or ""
        self.client_id = settings.oidc_client_id or ""
        self._secret = settings.oidc_client_secret
        self.group = settings.oidc_admin_group
        self.base = (settings.public_base_url or "").rstrip("/")
        self.redirect_uri = self.base + CALLBACK_PATH
        self.origin = ""
        self.flow_path = "/auth"
        self.configured = False
        # This gateway is single-worker. Expire unfinished browser flows on restart.
        self.pending: OrderedDict[str, Login] = OrderedDict()
        try:
            self.origin = _origin(self.base, https_only=False)
            self.flow_path = urlsplit(self.base).path + "/auth"
            self.provider_origin = _origin(self.issuer)
            _string(self.client_id)
            _string(self.group)
            if self._secret and self._secret.get_secret_value().strip():
                self.configured = True
        except ValueError:
            # Keep business endpoints available even when admin setup is incomplete.
            self.configured = False

    async def begin(self) -> tuple[str, str]:
        discovery = self.issuer.rstrip("/") + "/.well-known/openid-configuration"
        async with httpx.AsyncClient(timeout=8) as client:
            metadata = _json(await client.get(discovery))
        if metadata.get("issuer") != self.issuer:
            raise InvalidLogin()
        # Only send the client secret to the configured Authentik host.
        for key in (
            "authorization_endpoint",
            "token_endpoint",
            "jwks_uri",
            "userinfo_endpoint",
            "revocation_endpoint",
        ):
            if _origin(metadata.get(key)) != self.provider_origin:
                raise InvalidLogin()
        login = Login(
            metadata["token_endpoint"],
            metadata["jwks_uri"],
            metadata["userinfo_endpoint"],
            metadata["revocation_endpoint"],
        )
        challenge = (
            base64.urlsafe_b64encode(
                hashlib.sha256(login.verifier.encode("ascii")).digest()
            )
            .rstrip(b"=")
            .decode("ascii")
        )
        query = urlencode(
            {
                "response_type": "code",
                "client_id": self.client_id,
                "redirect_uri": self.redirect_uri,
                "scope": "openid profile email offline_access",
                "state": login.state,
                "nonce": login.nonce,
                "code_challenge": challenge,
                "code_challenge_method": "S256",
            }
        )
        while self.pending and (
            len(self.pending) >= 1024
            or next(iter(self.pending.values())).expires <= time.monotonic()
        ):
            self.pending.popitem(last=False)
        browser = secrets.token_urlsafe(32)
        self.pending[browser] = login
        return metadata["authorization_endpoint"] + "?" + query, browser

    def consume(self, browser: str, state: str) -> Login:
        login = self.pending.pop(browser, None)
        if (
            not login
            or login.expires <= time.monotonic()
            or not secrets.compare_digest(login.state, state)
        ):
            raise InvalidLogin()
        return login

    async def exchange(self, login: Login, code: str) -> tuple[Identity, Credentials]:
        assert self._secret is not None
        async with httpx.AsyncClient(timeout=8) as client:
            tokens = _json(
                await client.post(
                    login.token_endpoint,
                    data={
                        "grant_type": "authorization_code",
                        "client_id": self.client_id,
                        "client_secret": self._secret.get_secret_value(),
                        "code": _string(code, 4096),
                        "redirect_uri": self.redirect_uri,
                        "code_verifier": login.verifier,
                    },
                )
            )
            encoded = _string(tokens.get("id_token"), 128 * 1024)
            # Read fresh keys at sign-in so an Authentik signing-key rotation
            # never requires restarting the gateway.
            keys = _json(await client.get(login.jwks_uri)).get("keys")
        identity = self._verify(encoded, keys, login.nonce)
        return identity, Credentials.from_tokens(login, tokens)

    async def refresh(self, current: Credentials) -> Credentials:
        assert self._secret is not None
        endpoint = current.token_endpoint
        if (
            not endpoint
            or _origin(endpoint) != self.provider_origin
            or not current.refresh_token
        ):
            raise InvalidLogin()
        async with httpx.AsyncClient(timeout=8) as client:
            response = await client.post(
                endpoint,
                data={
                    "client_id": self.client_id,
                    "client_secret": self._secret.get_secret_value(),
                    "grant_type": "refresh_token",
                    "refresh_token": current.refresh_token,
                },
            )
            if response.status_code in (400, 401, 403):
                raise AccessDenied()
            # Only consume the OAuth tokens. Re-authorize against UserInfo
            # and the original verified subject before accepting any request.
            return Credentials.from_tokens(current, _json(response))

    async def revoke(self, credentials: Credentials) -> None:
        """Best effort after local deletion. Never follow redirects with tokens."""
        endpoint = credentials.revocation_endpoint
        if not endpoint or _origin(endpoint) != self.provider_origin:
            return
        assert self._secret is not None
        async with httpx.AsyncClient(timeout=3) as client:
            for hint, token in (
                ("refresh_token", credentials.refresh_token),
                ("access_token", credentials.access_token),
            ):
                if not token:
                    continue
                try:
                    response = await client.post(
                        endpoint,
                        data={
                            "client_id": self.client_id,
                            "client_secret": self._secret.get_secret_value(),
                            "token_type_hint": hint,
                            "token": token,
                        },
                    )
                    response.raise_for_status()
                except httpx.HTTPError as exc:
                    logger.warning(
                        "OIDC revocation unavailable (%s)", type(exc).__name__
                    )

    async def recheck(self, credentials: Credentials, subject: str) -> None:
        # Authentik evaluates the profile mapping against current memberships
        # on UserInfo requests. Never trust cached access-token claims here.
        if _origin(credentials.userinfo_endpoint) != self.provider_origin:
            raise InvalidLogin()
        async with httpx.AsyncClient(timeout=8) as client:
            if (
                credentials.expires_at is not None
                and credentials.expires_at <= time.time()
            ):
                raise AccessDenied()
            response = await client.get(
                credentials.userinfo_endpoint,
                headers={"Authorization": f"Bearer {credentials.access_token}"},
            )
            if response.status_code in (400, 401, 403):
                raise AccessDenied()
            claims = _json(response)
        if claims.get("sub") != subject:
            raise AccessDenied()
        self._require_group(claims)

    def _require_group(self, claims: dict[str, Any]) -> None:
        groups = claims.get("groups")
        if not isinstance(groups, list) or self.group not in groups:
            raise AccessDenied()

    def _verify(self, encoded: str, keys: object, nonce: str) -> Identity:
        header = jwt.get_unverified_header(encoded)
        kid = _string(header.get("kid"))
        if header.get("alg") != "RS256" or not isinstance(keys, list):
            raise InvalidLogin()
        matches = [
            key
            for key in keys
            if isinstance(key, dict)
            and key.get("kid") == kid
            and key.get("kty") == "RSA"
            and key.get("use", "sig") == "sig"
            and key.get("alg", "RS256") == "RS256"
        ]
        if len(matches) != 1:
            raise InvalidLogin()
        key = jwt.PyJWK.from_dict(matches[0], algorithm="RS256")
        claims = jwt.decode(
            encoded,
            key=key,
            algorithms=["RS256"],
            issuer=self.issuer,
            audience=self.client_id,
            options={"require": ["iss", "sub", "aud", "iat", "exp", "nonce"]},
        )
        if (
            claims.get("azp", self.client_id) != self.client_id
            or claims["aud"] not in (self.client_id, [self.client_id])
            or not secrets.compare_digest(_string(claims["nonce"]), nonce)
        ):
            raise InvalidLogin()
        subject = _string(claims["sub"], 255)
        self._require_group(claims)
        username = _string(claims.get("preferred_username") or subject, 256)
        email = _string(claims["email"], 320) if claims.get("email") else None
        return Identity(subject, username, email)
