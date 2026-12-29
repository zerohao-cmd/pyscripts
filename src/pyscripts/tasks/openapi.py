"""A public, per-endpoint OpenAPI document for clients of active REST services."""

from __future__ import annotations

from pyscripts.contracts.validation import wire_schema
from pyscripts.tasks.rest import (
    STATUS_PATH,
    RestTaskInfo,
    endpoint_path,
    response_model,
)
from pyscripts.tasks.service import endpoint_spec


def _schema(model, components):
    schema = model.model_json_schema(
        mode="serialization", ref_template="#/components/schemas/{model}"
    )
    components.update(schema.pop("$defs", {}))
    return schema


def _json(name):
    return {"application/json": {"schema": {"$ref": f"#/components/schemas/{name}"}}}


def _response(name, description):
    return {"description": description, "content": _json(name)}


def business_openapi(targets, include_task_id):
    components = {
        "TaskError": {
            "type": "object",
            "required": ["error_code"],
            "properties": {"error_code": {"type": "string"}},
        },
    }
    components["TaskInfo"] = _schema(RestTaskInfo, components)
    envelope = _schema(response_model(include_task_id), components)
    task_params = [
        {
            "name": "task_id",
            "in": "path",
            "required": True,
            "schema": {"type": "string", "format": "uuid"},
        }
    ]
    task_error = _response("TaskError", "Task error")
    status = _response("TaskInfo", "Current task status")
    paths = {
        STATUS_PATH: {
            "get": {
                "operationId": "getTaskStatus",
                "parameters": task_params,
                "responses": {"200": status, "default": task_error},
            }
        }
    }
    for target in targets:
        if "rest" not in target.io_type:
            continue
        endpoint = endpoint_spec(target)
        service = target.service_name
        base = endpoint_path(service, endpoint.id)
        name = f"{service}.{endpoint.id}"
        request_name, result_name = f"{name}.Request", f"{name}.Response"
        components[request_name] = wire_schema(endpoint.request_schema)
        components[result_name] = {
            **envelope,
            "title": result_name,
            "properties": {
                **envelope["properties"],
                "result": {
                    "anyOf": [wire_schema(endpoint.response_schema), {"type": "null"}]
                },
            },
        }
        body = {"required": True, "content": _json(request_name)}
        result = _response(
            result_name, "Execution result. Check status for business errors."
        )
        operation = {"tags": [service], "x-revision": target.revision}
        paths[base] = {
            "post": {
                **operation,
                "operationId": f"{name}.invoke",
                "requestBody": body,
                "responses": {
                    "200": result,
                    "default": {"description": "Invocation error"},
                },
            }
        }
        paths[base + "/{task_id}"] = {
            "put": {
                **operation,
                "operationId": f"{name}.submit",
                "requestBody": body,
                "parameters": task_params,
                "responses": {
                    "201": _response("TaskInfo", "Ray accepted the task"),
                    "200": status,
                    "409": task_error,
                    "default": task_error,
                },
            }
        }
        paths[base + "/{task_id}/result"] = {
            "get": {
                **operation,
                "operationId": f"{name}.result",
                "parameters": task_params,
                "responses": {
                    "200": result,
                    "202": _response("TaskError", "Result not ready"),
                    "404": task_error,
                    "410": task_error,
                    "default": task_error,
                },
            }
        }
    return {
        "openapi": "3.1.0",
        "info": {"title": "PyScripts REST services", "version": "1"},
        "paths": paths,
        "security": [{"apiToken": []}],
        "components": {
            "securitySchemes": {"apiToken": {"type": "http", "scheme": "bearer"}},
            "schemas": components,
        },
    }
