"""Derive a separate typed task API without modifying the business schema."""

from __future__ import annotations

import hashlib
import tempfile
from pathlib import Path, PurePosixPath

from google.protobuf.descriptor_pb2 import FileDescriptorSet

from pyscripts.contracts.builder import (
    ContractBuildError,
    ProtoContractPublisher,
    _atomic_zip,
)

COMMON = "pyscripts_tasks/v1/tasks.proto"
SOURCE = Path(__file__).parents[1] / "tasks" / COMMON
STATUS_METHOD = "/pyscripts.tasks.v1.TaskService/GetTaskStatus"


def methods(service: str, method: str) -> tuple[str, str]:
    package, _, name = service.rpartition(".")
    path = f"/{package}.tasks.{name.removesuffix('Service') or name}Tasks"
    return f"{path}/Submit{method}", f"{path}/Get{method}Result"


def build_task_bundle(uri: str, digest: str, publisher: ProtoContractPublisher):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        archive = publisher._obtain_artifact(uri, digest, root)
        source = root / "source"
        publisher._extract_archive(archive, source)
        files = sorted(source.rglob("*.proto"))
        descriptor = root / "schema.pb"
        publisher._run_protoc(source, files, descriptor)
        spec = FileDescriptorSet.FromString(descriptor.read_bytes())
        routes = {}
        common = source / COMMON
        common.parent.mkdir(parents=True, exist_ok=True)
        common.write_bytes(SOURCE.read_bytes())
        for file in spec.file:
            if not file.service or not file.package.startswith("pyscripts.generated."):
                continue
            code = [
                'syntax = "proto3";',
                f"package {file.package}.tasks;",
                f'import "{COMMON}";',
                f'import "{file.name}";',
            ]
            for service in file.service:
                for index, rpc in enumerate(service.method):
                    name = f"{file.package}.{service.name}"
                    submit, result = methods(name, rpc.name)
                    routes[f"/{name}/{rpc.name}"] = [submit, result]
                    if index == 0:
                        code.append(
                            "service " + submit.split("/")[1].split(".")[-1] + " {"
                        )
                    code += [
                        f"  rpc Submit{rpc.name}({rpc.input_type}) returns (.pyscripts.tasks.v1.TaskInfo);",
                        f"  rpc Get{rpc.name}Result(.pyscripts.tasks.v1.TaskRef) returns ({rpc.output_type});",
                    ]
                code.append("}")
            path = source / PurePosixPath(file.name).with_name("task_api.proto")
            path.write_text("\n".join(code) + "\n")
        if not routes:
            raise ContractBuildError("missing generated business services")
        files = sorted(source.rglob("*.proto"))
        publisher._run_protoc(source, files, descriptor)
        bundle = root / "task-proto.zip"
        _atomic_zip(
            bundle, {p.relative_to(source).as_posix(): p.read_bytes() for p in files}
        )
        data = bundle.read_bytes()
        return data, hashlib.sha256(data).hexdigest(), routes
