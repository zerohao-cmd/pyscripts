from __future__ import annotations

import json

from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse
from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError

from pyscripts.tasks.payloads import PayloadUnavailable
from pyscripts.tasks.service import Submission, TaskError, TaskInfo, canonical, identity

router = APIRouter(prefix="/v1/tasks", tags=["Tasks"])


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


async def handle(request, task_id, operation):
    api = request.app.state.tasks
    try:
        owner = await api.authenticate(request.headers.get("authorization"))
        key = identity(task_id)
        headers = {"Cache-Control": "no-store"}
        if operation == "result":
            return Response(
                await api.get_result(owner, key),
                media_type="application/json",
                headers=headers,
            )
        if operation == "status":
            info = await api.get_status(owner, key)
            created = False
        else:
            body = bytearray()
            async for chunk in request.stream():
                if len(body) + len(chunk) > api.settings.task_max_bytes:
                    raise TaskError(413, "REQUEST_TOO_LARGE")
                body.extend(chunk)
            try:
                data = json.loads(body.decode(), object_pairs_hook=unique_object)
                submission = Submission.model_validate(data)
                payload = canonical(submission.params)
            except (ValidationError, ValueError, RecursionError):
                raise TaskError(422, "INVALID_PAYLOAD") from None
            info, created = await api.submit(
                owner, key, submission.service, submission.endpoint, payload
            )
            headers["Location"] = f"/v1/tasks/{key}"
        return JSONResponse(
            info.model_dump(mode="json"),
            status_code=201 if created else 200,
            headers=headers,
        )
    except TaskError as exc:
        return error_response(exc)
    except (SQLAlchemyError, PayloadUnavailable, OSError, TimeoutError):
        return error_response(TaskError(503, "STORAGE_UNAVAILABLE"))


@router.put(
    "/{task_id}",
    response_model=TaskInfo,
    responses={201: {"model": TaskInfo}},
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": Submission.model_json_schema()}},
        }
    },
)
async def submit_task(request: Request, task_id: str):
    return await handle(request, task_id, "submit")


@router.get("/{task_id}", response_model=TaskInfo)
async def get_task_status(request: Request, task_id: str):
    return await handle(request, task_id, "status")


@router.get("/{task_id}/result", responses={202: {"description": "RESULT_NOT_READY"}})
async def get_task_result(request: Request, task_id: str):
    return await handle(request, task_id, "result")
