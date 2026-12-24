"""OIDC-only administration. Business API tokens have a separate trust boundary."""

from __future__ import annotations

import hmac
import logging
import secrets
from datetime import UTC, datetime, timedelta

import httpx
import jwt
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, RedirectResponse, Response
from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession
from starlette._utils import get_route_path

from pyscripts.config import Settings
from pyscripts.db import session_scope
from pyscripts.models import AdminSession, AdminUser
from pyscripts.oidc import (
    CALLBACK_PATH,
    LOGIN_TTL,
    AccessDenied,
    Authentik,
    Identity,
    InvalidLogin,
)
from pyscripts.schemas import AdminSessionResponse

logger = logging.getLogger(__name__)


class AdminAuth:
    def __init__(self, settings: Settings):
        self.provider = Authentik(settings)
        self.cookie = settings.admin_cookie_name
        self.flow_cookie = self.cookie + "_oidc"
        self.secure = settings.admin_cookie_secure or self.provider.origin.startswith(
            "https:"
        )
        self.ttl = settings.admin_session_ttl_seconds
        secret = settings.admin_session_secret
        key = secret.get_secret_value().encode() if secret else b""
        self.configured = self.provider.configured and len(key) >= 32
        # Session cookies are opaque. Rotate their namespace on any trust-policy change.
        policy = (
            f"{self.provider.issuer}\0{self.provider.client_id}\0"
            f"{self.provider.group}\0{self.provider.base}"
        )
        self._key = hmac.digest(key, policy.encode(), "sha256")

    def digest(self, token: str) -> str:
        return hmac.digest(self._key, token.encode(), "sha256").hex()

    async def issue(
        self, session: AsyncSession, identity: Identity, previous: str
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
                expires_at=now + timedelta(seconds=self.ttl),
            )
        )
        return token

    async def lookup(self, request: Request) -> AdminSessionResponse | None:
        token = request.cookies.get(self.cookie)
        if not token or len(token) != 43:
            return None
        async with request.app.state.session_factory() as session:
            row = (
                await session.execute(
                    select(AdminUser, AdminSession.expires_at)
                    .join(AdminSession, AdminSession.user_id == AdminUser.id)
                    .where(
                        AdminSession.token_hash == self.digest(token),
                        AdminSession.expires_at > datetime.now(UTC),
                        AdminUser.issuer == self.provider.issuer,
                    )
                )
            ).first()
        if row is None:
            return None
        user, expires = row
        return AdminSessionResponse(
            user_id=user.id,
            username=user.username,
            email=user.email,
            expires_at=expires if expires.tzinfo else expires.replace(tzinfo=UTC),
        )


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
            request.state.admin = await auth.lookup(request)
            if request.state.admin is None:
                response = JSONResponse({"detail": "administrator login required"}, 401)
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
            identity = await provider.exchange(pending, params.get("code", ""))
            async with session_scope(app.state.session_factory) as session:
                token = await auth.issue(
                    session, identity, request.cookies.get(auth.cookie, "")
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
                max_age=auth.ttl,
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
            async with session_scope(app.state.session_factory) as session:
                await session.execute(
                    delete(AdminSession).where(
                        AdminSession.token_hash == auth.digest(token)
                    )
                )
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
