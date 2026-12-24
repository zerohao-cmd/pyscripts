from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
from oidc_provider import local_provider

_VALUES = pytest.StashKey[dict[str, str]]()
_READS = pytest.StashKey[list[str]]()


def pytest_configure(config):
    # The ASGI entry point reads configuration during test collection. Start an
    # isolated HTTP service before importing it, also usable by subprocess tests.
    values = {"PYSCRIPTS_OBJECT_STORE_ENABLED": "false"}
    reads = []
    config.stash[_VALUES] = values
    config.stash[_READS] = reads

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_GET(self):
            if (
                self.path != "/api/v1/config"
                or self.headers.get("Authorization") != "Bearer cfg_test-suite"
            ):
                self.send_error(403)
                return
            reads.append(self.path)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(values).encode())

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    config.add_cleanup(server.server_close)
    config.add_cleanup(thread.join)
    config.add_cleanup(server.shutdown)
    patch = pytest.MonkeyPatch()
    config.add_cleanup(patch.undo)
    patch.setenv("CONFIG_BASE_URL", f"http://127.0.0.1:{server.server_port}")
    patch.setenv("CONFIG_TOKEN", "cfg_test-suite")


@pytest.fixture(scope="session")
def oidc_server(tmp_path_factory):
    with local_provider(tmp_path_factory.mktemp("oidc")) as provider:
        yield provider


@pytest.fixture
def codeconfig_reads(pytestconfig):
    reads = pytestconfig.stash[_READS]
    reads.clear()
    return reads


@pytest.fixture(autouse=True)
def platform_config(monkeypatch: pytest.MonkeyPatch, oidc_server, pytestconfig):
    values = pytestconfig.stash[_VALUES]
    for key, value in oidc_server.env.items():
        if key.startswith("PYSCRIPTS_"):
            monkeypatch.setitem(values, key, value)
        else:
            monkeypatch.setenv(key, value)
    return values
