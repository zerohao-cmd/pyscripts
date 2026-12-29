"""Run the downloadable projects independently, then publish their actual sources."""

import hashlib
import io
import os
import re
import runpy
import subprocess
import sys
import tomllib
import uuid
import zipfile
from pathlib import Path

import pyarrow as pa
import pytest
import ray
from fastapi.testclient import TestClient
from oidc_provider import login_admin
from sc_hook import SDK_VERSION
from test_service_calls import policy
from test_service_config import save
from test_tasks import create_token, enable_storage, settings, wait

from pyscripts.api import create_app

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "docs/examples"
PROJECTS = sorted(path.parent for path in EXAMPLES.rglob("pyproject.toml"))


def test_tutorial_snippets():
    for source in (ROOT / "docs/hook").glob("*.md"):
        for snippet in re.findall(
            r"```python\n(.*?)```", source.read_text(), re.DOTALL
        ):
            compile(snippet, str(source), "exec")


@pytest.mark.parametrize("project", PROJECTS, ids=lambda p: p.name)
def test_example_standalone(project):
    subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "tests"],
        cwd=project,
        check=True,
        timeout=45,
    )


def publish(client, tmp_path, project):
    name = project.name
    archive_path = tmp_path / f"{name}.zip"
    with zipfile.ZipFile(archive_path, "w") as archive:
        for path in [
            project / "pyproject.toml",
            project / "README.md",
            project / "tests/test_main.py",
            *project.glob("*.py"),
        ]:
            archive.write(path, path.relative_to(project))
    service = client.post(
        "/admin/services",
        json={"name": name, "git_url": f"https://example.invalid/{name}.git"},
    ).json()["id"]
    url = "/admin/services/" + service
    response = client.post(
        url + "/revisions/import",
        json={
            "revision": "v1",
            "artifact_uri": archive_path.as_uri(),
            "artifact_digest": hashlib.sha256(archive_path.read_bytes()).hexdigest(),
        },
    )
    assert response.status_code == 201, (name, response.text)
    config = {
        "multi-config": {
            "main:Product.label": "tea",
            "main:Product.cents": 300,
            "main:Delivery.cents": 0,
        },
        "etl-pipeline": {"minimum": 2},
    }.get(name)
    if config:
        form = client.get(url + "/config").json()
        active = client.post(url + "/config/versions", json=save(form, **config))
    else:
        active = client.post(f"{url}/revisions/{response.json()['id']}/activate")
    assert active.is_success, (name, active.text)
    return service


def check_grpc(client, tmp_path, headers):
    service = next(
        row for row in client.get("/v1/catalog").json() if row["name"] == "rest-grpc"
    )
    bundle = client.get(service["task_proto_bundle_url"])
    root = tmp_path / "generated"
    with zipfile.ZipFile(io.BytesIO(bundle.content)) as archive:
        archive.extractall(root)
    subprocess.run(
        [
            sys.executable,
            "-m",
            "grpc_tools.protoc",
            "-I.",
            "--python_out=.",
            "--grpc_python_out=.",
            *[str(p.relative_to(root)) for p in root.rglob("*.proto")],
        ],
        cwd=root,
        check=True,
        timeout=30,
    )
    result = subprocess.check_output(
        [sys.executable, EXAMPLES / "rest-grpc/grpc_client.py"],
        cwd=root,
        text=True,
        timeout=45,
        env={
            **os.environ,
            "PYTHONPATH": ".",
            "PYSCRIPTS_API_TOKEN": headers["Authorization"].split()[1],
            "GRPC_TARGET": f"127.0.0.1:{client.app.state.grpc_gateway.bound_port}",
        },
    )
    assert result.strip() == "['tea'] 2"


def test_tutorial_publication_and_calls(tmp_path):
    meta = tomllib.loads((ROOT / "pyscripts_hook/pyproject.toml").read_text())
    assert meta["project"]["version"] == SDK_VERSION
    namespace = uuid.uuid4().hex
    app = create_app(settings(tmp_path, ray_namespace=namespace))
    ray.init(num_cpus=4, namespace=namespace, include_dashboard=False)
    try:
        with TestClient(app) as client:
            login_admin(client)
            services = {p.name: publish(client, tmp_path, p) for p in PROJECTS}
            _, headers = create_token(client)

            def invoke(path, **params):
                body = client.post("/v1/services/" + path, headers=headers, json=params)
                assert body.status_code == 200, body.text
                return body.json()

            assert invoke("hello-world/add", a=1, b=2)["result"] == 3
            codec = runpy.run_path(str(EXAMPLES / "arrow-table/client.py"))
            rows = codec["encode"](pa.table({"value": [1, None, -2, 3]}))
            result = invoke("arrow-table/positive", rows=rows)
            assert result["status"] == "SUCCEEDED", result
            assert codec["decode"](result["result"]).to_pydict() == {"value": [1, 3]}
            assert invoke("rest-grpc/summarize", items=[{"sku": "tea", "quantity": 2}])[
                "result"
            ] == {"skus": ["tea"], "units": 2}
            assert invoke("internal-call/sum_squares", a=3, b=4)["result"] == 25
            assert invoke("multi-config/quote", quantity=2)["result"] == "tea 600"
            assert invoke("order-api/total", a=1, b=2)["status"] == "FAILED"
            policy(client, services["math-core"], services["order-api"], "add")
            assert invoke("order-api/total", a=1, b=2)["result"] == 3
            policy(client, services["math-core"], services["order-api"])
            assert invoke("order-api/total", a=1, b=2)["status"] == "FAILED"
            check_grpc(client, tmp_path, headers)

            enable_storage(app)
            key = str(uuid.uuid4())
            url = "/v1/services/etl-pipeline/run/" + key
            data = {"rows": [{"sku": "tea", "units": 3}, {"sku": "cup", "units": 1}]}
            submitted = client.put(url, headers=headers, json=data)
            assert submitted.is_success, submitted.text
            info = wait(client, "/v1/tasks/" + key, headers)
            assert info["status"] == "SUCCEEDED", info
            body = client.get(url + "/result", headers=headers).json()
            assert body["result"] == {"accepted": 1, "rejected": 1, "units": 3}
    finally:
        ray.shutdown()
