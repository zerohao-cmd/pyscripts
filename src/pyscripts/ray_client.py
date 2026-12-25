from __future__ import annotations

import asyncio
import threading
from pathlib import Path

import ray
import sc_hook

import pyscripts
from pyscripts.config import Settings

_ray_init_lock = threading.Lock()
_generation = 0


def connection_generation() -> int:
    """Handles from an earlier Ray client job cannot be reused after reconnect."""
    return _generation


def pyscripts_module_path() -> str:
    """Return a Ray-uploadable path for the control-plane worker package."""
    module_file = pyscripts.__file__
    if module_file is None:
        raise RuntimeError("cannot locate the pyscripts package")
    return str(Path(module_file).resolve().parent)


def hook_module_path() -> str:
    """Return the Hook package uploaded alongside the worker runtime."""

    module_file = sc_hook.__file__
    if module_file is None:
        raise RuntimeError("cannot locate the sc_hook package")
    return str(Path(module_file).resolve().parent)


def connect_ray(settings: Settings, *, reset_generation: int | None = None) -> None:
    """Connect once and upload worker code at the Ray Client job level.

    Ray only accepts local ``py_modules`` paths while initializing a job. Task
    and actor runtime environments must contain remote URIs, so their
    dependency-specific environments inherit this uploaded package instead.
    """
    global _generation
    with _ray_init_lock:
        if ray.is_initialized() and reset_generation != _generation:
            return
        # Ray Client can leave a disconnected session registered locally
        # after its data channel exceeds the reconnection grace period. In
        # that state is_initialized() is false, but a new init() fails with
        # "already connected with allow_multiple=True" until shutdown clears
        # the stale client context.
        ray.shutdown()
        _generation += 1
        ray.init(
            address=settings.ray_address,
            namespace=settings.ray_namespace,
            ignore_reinit_error=True,
            runtime_env={
                "py_modules": [pyscripts_module_path(), hook_module_path()],
                # A Ray Client job can remain in GCS after it has completed.
                # Eager installation would make every newly autoscaled worker
                # download the control package for all of those historical
                # jobs, including packages that have already expired in GCS.
                # Install this job environment only when one of its actors or
                # tasks is actually scheduled on the worker instead.
                "config": {"eager_install": False},
            },
        )


async def ensure_ray(settings: Settings, *, reset_generation: int | None = None) -> None:
    if ray.is_initialized() and reset_generation != _generation:
        return
    await asyncio.to_thread(connect_ray, settings, reset_generation=reset_generation)
