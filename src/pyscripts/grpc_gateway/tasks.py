"""Transport adapter for task submission, status and typed result reads."""

from __future__ import annotations

import grpc
from google.protobuf.message import DecodeError
from sqlalchemy.exc import SQLAlchemyError

from pyscripts.contracts.task_api import STATUS_METHOD
from pyscripts.tasks.payloads import PayloadUnavailable
from pyscripts.tasks.pyscripts_tasks.v1.tasks_pb2 import TaskInfo, TaskRef
from pyscripts.tasks.service import TaskError, identity

CODES = {
    401: grpc.StatusCode.UNAUTHENTICATED,
    404: grpc.StatusCode.NOT_FOUND,
    422: grpc.StatusCode.INVALID_ARGUMENT,
    413: grpc.StatusCode.RESOURCE_EXHAUSTED,
    429: grpc.StatusCode.RESOURCE_EXHAUSTED,
    503: grpc.StatusCode.UNAVAILABLE,
}


async def dispatch_task(api, path, route, payload, context):
    metadata = context.invocation_metadata()
    try:
        auth = next((v for k, v in metadata if k == "authorization"), None)
        owner = await api.authenticate(auth)
        if path == STATUS_METHOD or route[0] == "result":
            try:
                key = identity(TaskRef.FromString(payload).task_id)
            except DecodeError:
                raise TaskError(422, "INVALID_TASK_ID") from None
            if path != STATUS_METHOD:
                result = await api.get_result(owner, key, path)
                context.set_trailing_metadata(
                    (
                        ("pyscripts-task-id", str(key)),
                        ("pyscripts-request-id", str(key)),
                    )
                )
                return result
            info = await api.get_status(owner, key)
        else:
            ids = [v for k, v in metadata if k == "pyscripts-task-id"]
            if len(ids) != 1:
                raise TaskError(422, "INVALID_TASK_ID")
            info, _ = await api.submit(
                owner, identity(ids[0]), route[1], route[2], payload, method=path
            )
        return TaskInfo(
            **info.model_dump(mode="json", exclude_none=True)
        ).SerializeToString()
    except TaskError as exc:
        code = CODES.get(exc.status, grpc.StatusCode.FAILED_PRECONDITION)
        if exc.code == "TASK_ID_CONFLICT":
            code = grpc.StatusCode.ALREADY_EXISTS
        elif exc.code == "RESULT_TOO_LARGE":
            code = grpc.StatusCode.RESOURCE_EXHAUSTED
        detail = exc.code
    except (SQLAlchemyError, PayloadUnavailable, OSError, TimeoutError):
        code, detail = grpc.StatusCode.UNAVAILABLE, "STORAGE_UNAVAILABLE"
    await context.abort(
        code, detail, trailing_metadata=(("pyscripts-error-code", detail),)
    )
