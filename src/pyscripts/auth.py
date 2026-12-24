"""OIDC-only administration. Business API tokens have a separate trust boundary."""

from __future__ import annotations

import asyncio
import base64
import hmac
import json
import logging
import secrets
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from weakref import WeakValueDictionary

import httpx
import jwt
from cryptography.fernet import Fernet, InvalidToken
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, RedirectResponse, Response
from sqlalchemy import delete, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette._utils import get_route_path

from pyscripts.config import Settings
from pyscripts.db import session_scope
from pyscripts.models import AdminSession, AdminUser, WebSessionKey
from pyscripts.oidc import (
    CALLBACK_PATH,
    LOGIN_TTL,
    AccessDenied,
    Authentik,
    Credentials,
    Identity,
    InvalidLogin,
)
from pyscripts.schemas import AdminSessionResponse

logger = logging.getLogger(__name__)

SESSION_COOKIE = "pyscripts_admin_session"
SESSION_TTL = 8 * 60 * 60
RECHECK_INTERVAL = timedelta(minutes=5)


def _utc(value: datetime) -> datetime:
    # SQLite drops timezone metadata on read.
    return value if value.tzinfo else value.replace(tzinfo=UTC)


class AdminAuth:
    def __init__(self, settings: Settings):
        self.provider = Authentik(settings)
        self.cookie = SESSION_COOKIE
        self.flow_cookie = self.cookie + "_oidc"
        self.secure = self.provider.origin.startswith("https:")
        self._key: bytes | None = None
        self._locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()

    async def initialize(self, session: AsyncSession) -> None:
        # A concurrent startup may have inserted the singleton after our SELECT.
        key = await session.get(WebSessionKey, 1)
        if key is None:
            insert = (
                sqlite_insert
                if session.get_bind().dialect.name == "sqlite"
                else pg_insert
            )
            await session.execute(
                insert(WebSessionKey)
                .values(id=1, secret=secrets.token_bytes(32))
                .on_conflict_do_nothing(index_elements=[WebSessionKey.id])
            )
            key = await session.get_one(WebSessionKey, 1)
        if len(key.secret) != 32:
            raise RuntimeError("Invalid database Web session key")
        # Session cookies are opaque. Rotate their namespace on any trust-policy change.
        policy = (
            f"{self.provider.issuer}\0{self.provider.client_id}\0"
            f"{self.provider.group}\0{self.provider.base}"
        )
        self._key = hmac.digest(key.secret, policy.encode(), "sha256")

    @property
    def configured(self) -> bool:
        return self.provider.configured and self._key is not None

    def _cipher(self, token: str) -> Fernet:
        # Restoring a DB dump alone must not reveal the provider credentials.
        # The random browser cookie is never persisted by the gateway.
        assert self._key is not None
        key = hmac.digest(self._key, b"oidc\0" + token.encode(), "sha256")
        return Fernet(base64.urlsafe_b64encode(key))

    def _seal(self, token: str, credentials: Credentials) -> bytes:
        return self._cipher(token).encrypt(json.dumps(asdict(credentials)).encode())

    def _open(self, token: str, sealed: bytes) -> Credentials:
        return Credentials(**json.loads(self._cipher(token).decrypt(sealed)))

    def digest(self, token: str) -> str:
        assert self._key is not None
        return hmac.digest(self._key, token.encode(), "sha256").hex()

    async def issue(
        self,
        session: AsyncSession,
        identity: Identity,
        credentials: Credentials,
        previous: str,
    ) -> str:
        now = datetime.now(UTC)
        profile = {
            "username": identity.username,
            "email": identity.email,
            "last_login_at": now,
        }
        insert = (
            sqlite_insert if session.get_bind().dialect.name == "sqlite" else pg_insert
        )
        user_id = await session.scalar(
            insert(AdminUser)
            .values(issuer=self.provider.issuer, subject=identity.subject, **profile)
            .on_conflict_do_update(index_elements=["issuer", "subject"], set_=profile)
            .returning(AdminUser.id)
        )
        await session.execute(
            delete(AdminSession).where(
                (AdminSession.expires_at <= now)
                | (AdminSession.token_hash == self.digest(previous))
            )
        )
        token = secrets.token_urlsafe(32)
        session.add(
            AdminSession(
                token_hash=self.digest(token),
                user_id=user_id,
                expires_at=now + timedelta(seconds=SESSION_TTL),
                recheck_at=credentials.next_check(now, RECHECK_INTERVAL),
                oidc_credentials=self._seal(token, credentials),
            )
        )
        return token

    async def lookup(self, request: Request) -> AdminSessionResponse | None:
        token = request.cookies.get(self.cookie)
        if not token or len(token) != 43:
            return None
        digest = self.digest(token)
        # Serialize concurrent requests from tabs sharing one cookie. The
        # gateway runs one worker. Never hold a DB connection across OIDC I/O.
        lock = self._locks.setdefault(digest, asyncio.Lock())
        async with lock:
            factory = request.app.state.session_factory
            async with factory() as session:
                row = (
                    await session.execute(
                        select(AdminUser, AdminSession)
                        .join(AdminSession, AdminSession.user_id == AdminUser.id)
                        .where(
                            AdminSession.token_hash == digest,
                            AdminSession.expires_at > datetime.now(UTC),
                            AdminUser.issuer == self.provider.issuer,
                        )
                    )
                ).first()
            if row is None:
                return None
            user, saved = row
            if _utc(saved.recheck_at) <= datetime.now(UTC):
                try:
                    credentials = self._open(token, saved.oidc_credentials)
                    if credentials.refresh_due:
                        credentials = await self.provider.refresh(credentials)
                        # A successful rotation consumes the old refresh token.
                        # Persist its replacement before UserInfo I/O, leaving
                        # the check due until live membership is confirmed.
                        if not await self._update_live(
                            factory,
                            digest,
                            oidc_credentials=self._seal(token, credentials),
                        ):
                            await self.provider.revoke(credentials)
                            return None
                    await self.provider.recheck(credentials, user.subject)
                except (AccessDenied, InvalidToken, ValueError, TypeError, KeyError):
                    await self.revoke(factory, token)
                    return None
                if not await self._update_live(
                    factory,
                    digest,
                    recheck_at=credentials.next_check(
                        datetime.now(UTC), RECHECK_INTERVAL
                    ),
                ):
                    return None
        return AdminSessionResponse(
            user_id=user.id,
            username=user.username,
            email=user.email,
            expires_at=_utc(saved.expires_at),
        )

    @staticmethod
    async def _update_live(
        factory: async_sessionmaker[AsyncSession],
        digest: str,
        **values: bytes | datetime,
    ) -> bool:
        # Logout or expiry during the network call takes precedence.
        async with session_scope(factory) as session:
            updated = await session.scalar(
                update(AdminSession)
                .where(
                    AdminSession.token_hash == digest,
                    AdminSession.expires_at > datetime.now(UTC),
                )
                .values(**values)
                .returning(AdminSession.token_hash)
            )
        return updated is not None

    async def revoke(
        self, factory: async_sessionmaker[AsyncSession], token: str
    ) -> None:
        # Delete and commit first, even if the provider cannot be reached.
        async with session_scope(factory) as session:
            sealed = await session.scalar(
                delete(AdminSession)
                .where(AdminSession.token_hash == self.digest(token))
                .returning(AdminSession.oidc_credentials)
            )
        if sealed is not None:
            try:
                await self.provider.revoke(self._open(token, sealed))
            except (InvalidToken, ValueError, TypeError, KeyError):
                logger.warning("Invalid OIDC credentials in revoked session")


def install(app: FastAPI, settings: Settings) -> None:
    auth = AdminAuth(settings)
    provider = auth.provider
    app.state.admin_auth = auth

    @app.middleware("http")
    async def admin_access(request: Request, call_next):
        # Match the same root_path handling as Starlette routing behind a proxy.
        path = get_route_path(request.scope)
        if not path.startswith(("/admin/", "/auth/")):
            return await call_next(request)
        if path == CALLBACK_PATH:
            # Uvicorn reads the ASGI scope when writing the access log.
            request.state.oidc_params = request.query_params
            request.scope["query_string"] = b""
        if not auth.configured and path != "/auth/providers":
            response = JSONResponse({"detail": "OIDC login is not configured"}, 503)
        elif (
            request.method not in {"GET", "HEAD", "OPTIONS"}
            and request.headers.get("origin", provider.origin) != provider.origin
        ):
            response = JSONResponse({"detail": "Invalid request origin"}, 403)
        elif path.startswith("/admin/") or path == "/auth/session":
            try:
                request.state.admin = await auth.lookup(request)
            except httpx.HTTPError as exc:
                logger.warning(
                    "OIDC permission check unavailable (%s)", type(exc).__name__
                )
                response = JSONResponse(
                    {"detail": "OIDC permission check unavailable"}, 503
                )
            else:
                if request.state.admin is None:
                    response = JSONResponse(
                        {"detail": "administrator login required"}, 401
                    )
                    if auth.cookie in request.cookies:
                        response.delete_cookie(
                            auth.cookie,
                            path="/",
                            secure=auth.secure,
                            httponly=True,
                            samesite="strict",
                        )
                else:
                    response = await call_next(request)
        else:
            response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        response.headers["Referrer-Policy"] = "no-referrer"
        return response

    @app.get("/auth/providers")
    async def providers() -> dict:
        return {"oidc": auth.configured, "name": "Authentik"}

    @app.get("/auth/oidc/login")
    async def login(request: Request) -> Response:
        if (
            request.url.netloc.lower()
            != httpx.URL(provider.origin).netloc.decode().lower()
        ):
            # Bind the temporary cookie to the canonical callback host.
            return RedirectResponse(provider.base + "/auth/oidc/login", 303)
        try:
            url, browser = await provider.begin()
        except (httpx.HTTPError, ValueError) as exc:
            logger.warning("OIDC discovery failed (%s)", type(exc).__name__)
            return RedirectResponse("/?login_error=provider", 303)
        response = RedirectResponse(url, 303)
        response.set_cookie(
            auth.flow_cookie,
            browser,
            max_age=LOGIN_TTL,
            path=provider.flow_path,
            secure=auth.secure,
            httponly=True,
            samesite="lax",
        )
        return response

    @app.get(CALLBACK_PATH)
    async def callback(request: Request) -> Response:
        params = request.state.oidc_params
        browser = request.cookies.get(auth.flow_cookie, "")
        try:
            pending = provider.consume(browser, params.get("state", ""))
            if any(
                len(params.getlist(k)) > 1 for k in ("state", "code", "iss", "error")
            ):
                raise InvalidLogin()
            if params.get("iss", provider.issuer) != provider.issuer:
                raise InvalidLogin()
            if "error" in params:
                raise AccessDenied()
            identity, credentials = await provider.exchange(
                pending, params.get("code", "")
            )
            async with session_scope(app.state.session_factory) as session:
                token = await auth.issue(
                    session, identity, credentials, request.cookies.get(auth.cookie, "")
                )
        except AccessDenied:
            response = RedirectResponse("/?login_error=denied", 303)
        except (httpx.HTTPError, SQLAlchemyError) as exc:
            logger.warning("OIDC sign-in unavailable (%s)", type(exc).__name__)
            response = RedirectResponse("/?login_error=provider", 303)
        except (jwt.PyJWTError, ValueError, TypeError, OverflowError) as exc:
            logger.warning("OIDC sign-in rejected (%s)", type(exc).__name__)
            response = RedirectResponse("/?login_error=invalid", 303)
        else:
            response = RedirectResponse("/", 303)
            response.set_cookie(
                auth.cookie,
                token,
                max_age=SESSION_TTL,
                path="/",
                secure=auth.secure,
                httponly=True,
                samesite="strict",
            )
        response.delete_cookie(
            auth.flow_cookie,
            path=provider.flow_path,
            secure=auth.secure,
            httponly=True,
            samesite="lax",
        )
        return response

    @app.get("/auth/session")
    async def current(request: Request) -> AdminSessionResponse:
        return request.state.admin

    @app.post("/auth/logout", status_code=204)
    async def logout(request: Request) -> Response:
        provider.pending.pop(request.cookies.get(auth.flow_cookie, ""), None)
        token = request.cookies.get(auth.cookie)
        if token:
            await auth.revoke(app.state.session_factory, token)
        response = Response(status_code=204)
        response.delete_cookie(
            auth.cookie, path="/", secure=auth.secure, httponly=True, samesite="strict"
        )
        response.delete_cookie(
            auth.flow_cookie,
            path=provider.flow_path,
            secure=auth.secure,
            httponly=True,
            samesite="lax",
        )
        return response
