import base64
import json
import os
from urllib.request import Request, urlopen

import pyarrow as pa


def encode(table):
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return base64.b64encode(sink.getvalue()).decode("ascii")


def decode(value):
    with pa.ipc.open_stream(base64.b64decode(value, validate=True)) as reader:
        return reader.read_all()


if __name__ == "__main__":
    table = pa.table({"value": [1, None, -2, 3]})
    request = Request(
        os.environ["BASE_URL"].rstrip("/") + "/v1/services/arrow-table/positive",
        data=json.dumps({"rows": encode(table)}).encode(),
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer " + os.environ["PYSCRIPTS_API_TOKEN"],
        },
    )
    with urlopen(request, timeout=60) as response:
        body = json.load(response)
    if body["status"] != "SUCCEEDED":
        raise RuntimeError(body["error"])
    print(decode(body["result"]).to_pydict())
