"""REST task routes. Both registration URLs share the same identity and digest."""

from __future__ import annotations

import json

from fastapi import APIRouter, FastAPI, Request, Response
from fastapi.responses import JSONResponse
from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError

from pyscripts.schemas import InvocationResponse, LegacyInvocationResponse
from pyscripts.tasks.payloads import PayloadUnavailable
from pyscripts.tasks.service import Submission, TaskError, TaskInfo, canonical, identity

SERVICE_PATH = "/v1/services/{service_name}/{endpoint_id}"
SUBMIT_PATH = SERVICE_PATH + "/{task_id}"
RESULT_PATH = SUBMIT_PATH + "/result"
STATUS_PATH = "/v1/tasks/{task_id}"
router = APIRouter(tags=["Tasks"])


def endpoint_path(service: str, endpoint: str) -> str:
    return SERVICE_PATH.format(service_name=service, endpoint_id=endpoint)


class RestTaskInfo(TaskInfo):
    """REST discovery links must not leak into the shared gRPC TaskInfo."""

    status_url: str
    result_url: str | None


def task_response(info: TaskInfo) -> RestTaskInfo:
    result_url = None
    if info.transport == "REST" or "REST" in info.available_formats:
        result_url = (
            f"{endpoint_path(info.service, info.endpoint)}/{info.task_id}/result"
        )
    return RestTaskInfo(
        **info.model_dump(),
        status_url=STATUS_PATH.format(task_id=info.task_id),
        result_url=result_url,
    )


def unique_object(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate keys")
    return obj


def error_response(error):
    headers = {"Cache-Control": "no-store"}
    if error.status == 401:
        headers["WWW-Authenticate"] = "Bearer"
    if error.status in (202, 429, 503):
        headers["Retry-After"] = "1"
    return JSONResponse(
        {"error_code": error.code}, status_code=error.status, headers=headers
    )


async def read_submission(request: Request, target: tuple[str, str] | None):
    body = bytearray()
    limit = request.app.state.tasks.settings.task_max_bytes
    async for chunk in request.stream():
        if len(body) + len(chunk) > limit:
            raise TaskError(413, "REQUEST_TOO_LARGE")
        body.extend(chunk)
    try:
        data = json.loads(body.decode(), object_pairs_hook=unique_object)
        # Never infer the protocol from business keys such as "params" or "task_id".
        if target is not None:
            data = {"service": target[0], "endpoint": target[1], "params": data}
        submission = Submission.model_validate(data)
        return submission, canonical(submission.params)
    except (ValueError, RecursionError):
        raise TaskError(422, "INVALID_PAYLOAD") from None


async def handle(request, task_id, operation, target=None):
    api = request.app.state.tasks
    try:
        owner = await api.authenticate(request.headers.get("authorization"))
        key = identity(task_id)
        headers = {"Cache-Control": "no-store"}
        if operation == "result":
            data = await api.get_result(owner, key, rest_target=target)
            if target is not None:
                # Preserve the original bytes (including "endpoint") on the old
                # URL. The new URL exposes exactly the configured POST envelope.
                model = response_model(api.settings.sync_rest_task_id)
                try:
                    data = model.model_validate_json(data).model_dump_json()
                except ValidationError:
                    raise PayloadUnavailable from None
            return Response(data, media_type="application/json", headers=headers)
        if operation == "status":
            info = await api.get_status(owner, key)
            created = False
        else:
            submission, payload = await read_submission(request, target)
            info, created = await api.submit(
                owner, key, submission.service, submission.endpoint, payload
            )
        response = task_response(info)
        if operation == "submit":
            headers["Location"] = response.status_url
        return JSONResponse(
            response.model_dump(mode="json"),
            status_code=201 if created else 200,
            headers=headers,
        )
    except TaskError as exc:
        return error_response(exc)
    except (SQLAlchemyError, PayloadUnavailable, OSError, TimeoutError):
        return error_response(TaskError(503, "STORAGE_UNAVAILABLE"))


def request_body(schema):
    return {
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": schema}},
        }
    }


@router.put(
    SUBMIT_PATH,
    response_model=RestTaskInfo,
    responses={201: {"model": RestTaskInfo}},
    openapi_extra=request_body({"type": "object"}),
)
async def submit_endpoint_task(
    request: Request, service_name: str, endpoint_id: str, task_id: str
):
    """Submit the same JSON object as the synchronous POST. See /v1/openapi.json."""
    return await handle(request, task_id, "submit", (service_name, endpoint_id))


@router.put(
    STATUS_PATH,
    response_model=RestTaskInfo,
    responses={201: {"model": RestTaskInfo}},
    openapi_extra=request_body(Submission.model_json_schema()),
    deprecated=True,
)
async def submit_task(request: Request, task_id: str):
    """Compatibility route for the original {service, endpoint, params} envelope."""
    return await handle(request, task_id, "submit")


@router.get(STATUS_PATH, response_model=RestTaskInfo)
async def get_task_status(request: Request, task_id: str):
    return await handle(request, task_id, "status")


@router.get(
    STATUS_PATH + "/result",
    responses={202: {"description": "RESULT_NOT_READY"}},
    deprecated=True,
)
async def get_task_result(request: Request, task_id: str):
    """Read the original, unmodified REST result for existing clients."""
    return await handle(request, task_id, "result")


async def get_endpoint_result(
    request: Request, service_name: str, endpoint_id: str, task_id: str
):
    """Read the result for the original service and endpoint, even after a release."""
    return await handle(request, task_id, "result", (service_name, endpoint_id))


def response_model(include_task_id: bool):
    return InvocationResponse if include_task_id else LegacyInvocationResponse


def install(app: FastAPI, include_task_id: bool):
    app.include_router(router)
    app.add_api_route(
        RESULT_PATH,
        get_endpoint_result,
        tags=["Tasks"],
        methods=["GET"],
        response_model=response_model(include_task_id),
        responses={202: {"description": "RESULT_NOT_READY"}},
    )
