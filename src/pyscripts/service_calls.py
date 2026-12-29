"""Administrator policy and route publication for Ray-local service calls."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import uuid

from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import BaseModel, Field
from ray.exceptions import RayError
from sqlalchemy import delete, select
from sqlalchemy.exc import SQLAlchemyError

from pyscripts.db import session_scope
from pyscripts.grpc_gateway.registry import GrpcRouteRegistry
from pyscripts.models import InvocationExecution, Revision, Service, ServiceCallGrant
from pyscripts.repository import PlatformRepository
from pyscripts.service_config import ConfigError

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/admin")


class PlatformRoutes(GrpcRouteRegistry):
    """Read both routing tables in one refresh and serialize concurrent updates."""

    def __init__(self, scheduler):
        super().__init__()
        self._scheduler = scheduler
        self._lock = asyncio.Lock()

    async def refresh(self, session_factory) -> int:
        async with self._lock:
            async with session_factory() as session:
                await self.load_history(session)
                repo = PlatformRepository(session)
                targets = await repo.list_active_endpoints()
                active = {target.service_id for target in targets}
                routes = []
                for target in targets:
                    if "service" in target.io_type:
                        try:
                            routes.append(await repo.bind_config(target))
                        except ConfigError:
                            # Missing production configuration makes this route unavailable.
                            continue
                grants = {
                    (g.caller_id, g.service_id, g.endpoint_id)
                    for g in await session.scalars(select(ServiceCallGrant))
                    if g.caller_id in active
                }
            generation = self.replace(targets)
            if hasattr(self._scheduler, "publish_routes"):
                await self._scheduler.publish_routes(routes, grants)
            return generation


class Grant(BaseModel):
    caller_id: uuid.UUID
    endpoint_id: str = Field(min_length=1, max_length=128)


class UpdateCallers(BaseModel):
    expected_version: str
    grants: list[Grant]


async def _policy(session, service: Service) -> dict:
    exports = []
    if service.active_revision_id:
        revision = await session.get(Revision, service.active_revision_id)
        exports = sorted(
            item["id"]
            for item in revision.manifest["endpoints"]
            if "service" in item.get("io_type", ())
        )
    names = dict(
        (
            await session.execute(
                select(Service.id, Service.name)
                .where(Service.id != service.id)
                .order_by(Service.name)
            )
        ).all()
    )
    incoming, outgoing = [], []
    for grant in await session.scalars(
        select(ServiceCallGrant)
        .where(
            (ServiceCallGrant.service_id == service.id)
            | (ServiceCallGrant.caller_id == service.id)
        )
        .order_by(
            ServiceCallGrant.service_id,
            ServiceCallGrant.caller_id,
            ServiceCallGrant.endpoint_id,
        )
    ):
        if grant.service_id == service.id:
            incoming.append(
                {"caller_id": grant.caller_id, "endpoint_id": grant.endpoint_id}
            )
        elif grant.service_id in names:
            outgoing.append(
                {"service": names[grant.service_id], "endpoint_id": grant.endpoint_id}
            )
    version = hashlib.sha256(
        f"{service.id}:{service.active_revision_id}:{incoming}".encode()
    ).hexdigest()
    return {
        "version": version,
        "active_revision_id": service.active_revision_id,
        "endpoints": exports,
        "callers": [{"id": key, "name": value} for key, value in names.items()],
        "grants": incoming,
        "outgoing": outgoing,
    }


@router.get("/services/{service_id}/callers")
async def get_callers(service_id: uuid.UUID, request: Request):
    async with request.app.state.session_factory() as session:
        return await _policy(
            session, await PlatformRepository(session).get_service(service_id)
        )


@router.put("/services/{service_id}/callers")
async def set_callers(service_id: uuid.UUID, body: UpdateCallers, request: Request):
    state = request.app.state
    async with session_scope(state.session_factory) as session:
        service = await PlatformRepository(session).lock_service(service_id)
        current = await _policy(session, service)
        if current["version"] != body.expected_version:
            raise HTTPException(
                409, "Service release or grants changed. Reload and try again."
            )
        callers = {item["id"] for item in current["callers"]}
        grants = {(grant.caller_id, grant.endpoint_id) for grant in body.grants}
        if len(grants) != len(body.grants) or any(
            caller not in callers or endpoint not in current["endpoints"]
            for caller, endpoint in grants
        ):
            raise HTTPException(
                422, "Invalid caller, unexported endpoint or duplicate grant"
            )
        await session.execute(
            delete(ServiceCallGrant).where(ServiceCallGrant.service_id == service_id)
        )
        session.add_all(
            ServiceCallGrant(
                service_id=service_id,
                caller_id=caller,
                endpoint_id=endpoint,
                created_by=request.state.admin.username,
            )
            for caller, endpoint in grants
        )
        await session.flush()
        policy = await _policy(session, service)
    try:
        await state.grpc_routes.refresh(state.session_factory)
    except (OSError, RayError, RuntimeError, SQLAlchemyError, ValueError) as exc:
        logger.warning(
            "Grant publication pending for %s (%s)", service_id, type(exc).__name__
        )
        raise HTTPException(
            503, "Grants saved. Routing update pending, reload before editing."
        ) from None
    return policy


@router.get("/invocations/{invocation_id}/calls")
async def service_calls(invocation_id: uuid.UUID, request: Request, response: Response):
    response.headers["Cache-Control"] = "no-store"
    async with request.app.state.session_factory() as session:
        row = (
            await session.execute(
                select(InvocationExecution.service_calls).where(
                    InvocationExecution.invocation_id == invocation_id
                )
            )
        ).first()
        if row is None:
            raise HTTPException(404, "Invocation not found")
        return row[0] or []
