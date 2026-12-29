"""Run in a clean directory containing the generated rest-grpc modules."""

import os
from importlib import import_module
from pathlib import Path

import grpc
from google.protobuf.json_format import ParseDict


def main():
    # The service UUID and major version are part of this generated package.
    (module,) = Path.cwd().glob("pyscripts_rest_grpc_s*_sdk_proto/v*/service_pb2.py")
    package = ".".join(module.parent.relative_to(Path.cwd()).parts)
    messages = import_module(package + ".service_pb2")
    stubs = import_module(package + ".service_pb2_grpc")

    request = ParseDict(
        {"items": [{"sku": "tea", "quantity": "2"}]},
        messages.SummarizeRequest(),
    )
    auth = (("authorization", "Bearer " + os.environ["PYSCRIPTS_API_TOKEN"]),)
    with grpc.insecure_channel(os.environ["GRPC_TARGET"]) as channel:
        stub = stubs.RestGrpcServiceStub(channel)
        reply = stub.Summarize(request, metadata=auth, timeout=30)
        if reply.execution.status != 1:
            raise RuntimeError(reply.execution.error)
        print(list(reply.skus), reply.units)


if __name__ == "__main__":
    main()
