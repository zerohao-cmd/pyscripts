from __future__ import annotations

import subprocess
import sys


def test_worker_runtime_imports_without_protocol_compiler() -> None:
    """Ray's head/worker images need runtime codecs, not grpcio-tools."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import importlib.abc
import sys

class NoProtocolCompiler(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == "grpc_tools" or fullname.startswith("grpc_tools."):
            raise ModuleNotFoundError("No module named 'grpc_tools'")

sys.meta_path.insert(0, NoProtocolCompiler())

from pyscripts.runtime.actor import UnifiedActor
from pyscripts.runtime.compute import ComputeTask
from pyscripts.contracts.validation import decode_value
from pyscripts.contracts.temporal import datetime_from_milliseconds

assert decode_value(1234, {"type": "Datetime"}) == datetime_from_milliseconds(1234)
assert "pyscripts.contracts.builder" not in sys.modules
assert "grpc_tools" not in sys.modules
""",
        ],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
