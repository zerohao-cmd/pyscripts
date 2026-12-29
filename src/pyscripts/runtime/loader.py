from __future__ import annotations

import asyncio
import builtins
import contextvars
import fcntl
import hashlib
import importlib
import importlib.machinery
import inspect
import json
import shutil
import sys
import tempfile
import types
import urllib.parse
import urllib.request
import uuid
import zipfile
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from google.protobuf import descriptor_pool
from sc_hook import RemoteCallBackend, RemoteFunc, use_remote_call_backend
from sc_hook._config import ConfigSnapshot, execution_config

from pyscripts.contracts.validation import ContractValidationError, encode_value
from pyscripts.runtime.output import (
    ExecutionOutcome,
    capture_output,
    error_summary,
    sanitize,
)
from pyscripts.runtime.protobuf import (
    GrpcCodec,
    GrpcEndpointDefinition,
    generated_request_arguments,
    generated_response_value,
    load_grpc_codecs,
)
from pyscripts.runtime.target import manifest_timeout

TaskType = Literal["io", "compute"]
VersionState = Literal["LOADING", "READY", "DRAINING"]


@dataclass(frozen=True, slots=True)
class ArtifactImportScope:
    module_prefix: str
    local_roots: frozenset[str]


_artifact_import_scope: contextvars.ContextVar[ArtifactImportScope | None] = (
    contextvars.ContextVar("pyscripts_artifact_import_scope", default=None)
)
_original_import = builtins.__import__


def _artifact_aware_import(
    name: str,
    globals: dict[str, Any] | None = None,
    locals: dict[str, Any] | None = None,
    fromlist: tuple[str, ...] | list[str] = (),
    level: int = 0,
) -> Any:
    """Resolve artifact-local absolute imports inside the active revision."""

    scope = _artifact_import_scope.get()
    root_name = name.partition(".")[0]
    if level != 0 or scope is None or root_name not in scope.local_roots:
        return _original_import(name, globals, locals, fromlist, level)

    translated = f"{scope.module_prefix}.{name}"
    if fromlist:
        return _original_import(translated, globals, locals, fromlist, 0)

    # For ``import src.module``, Python expects __import__ to return the local
    # top-level ``src`` package rather than the private runtime namespace root.
    _original_import(translated, globals, locals, ("*",), 0)
    return sys.modules[f"{scope.module_prefix}.{root_name}"]


if builtins.__import__ is not _artifact_aware_import:
    builtins.__import__ = _artifact_aware_import


class RuntimeLoadError(RuntimeError):
    pass


class VersionDrainingError(RuntimeError):
    pass


def _normalized_digest(value: str) -> str:
    digest = value.removeprefix("sha256:").lower()
    if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
        raise RuntimeLoadError("artifact digest must be a SHA-256 hex digest")
    return digest


class ArtifactArchiveCache:
    """Node-local, content-addressed archive cache shared by worker processes."""

    def __init__(self, root: Path):
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)

    def obtain(self, artifact_uri: str, expected_digest: str) -> Path:
        digest = _normalized_digest(expected_digest)
        archive_path = self.root / f"{digest}.zip"
        lock_path = self.root / f"{digest}.lock"
        with lock_path.open("a+b") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            if archive_path.is_file() and self._digest(archive_path) == digest:
                return archive_path
            archive_path.unlink(missing_ok=True)
            temporary = self.root / f".{digest}.{uuid.uuid4().hex}.part"
            try:
                self._download(artifact_uri, temporary)
                actual = self._digest(temporary)
                if actual != digest:
                    raise RuntimeLoadError(
                        f"artifact digest mismatch: expected {digest}, got {actual}"
                    )
                temporary.replace(archive_path)
            finally:
                temporary.unlink(missing_ok=True)
            return archive_path

    @staticmethod
    def _download(artifact_uri: str, destination: Path) -> None:
        parsed = urllib.parse.urlparse(artifact_uri)
        if parsed.scheme in {"", "file"}:
            source = Path(urllib.request.url2pathname(parsed.path or artifact_uri))
            if not source.is_file():
                raise RuntimeLoadError(f"artifact does not exist: {source}")
            shutil.copyfile(source, destination)
            return
        if parsed.scheme in {"http", "https"}:
            with (
                urllib.request.urlopen(artifact_uri, timeout=60) as response,
                destination.open("wb") as output,
            ):
                shutil.copyfileobj(response, output)
            return
        raise RuntimeLoadError(
            "artifact URI must use file, http, or https; use a presigned URL for S3"
        )

    @staticmethod
    def _digest(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as source:
            for chunk in iter(lambda: source.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()


@dataclass(frozen=True, slots=True)
class EndpointDefinition:
    id: str
    task_type: TaskType
    entrypoint: str
    grpc: GrpcEndpointDefinition | None = None
    parameters: dict[str, dict[str, Any]] = field(default_factory=dict)
    response_schema: dict[str, Any] = field(default_factory=dict)
    io_type: tuple[str, ...] = ("rest",)
    time_out: float | None = None

    @classmethod
    def from_manifest(cls, value: Mapping[str, Any]) -> EndpointDefinition:
        grpc_value = value.get("grpc")
        grpc = (
            GrpcEndpointDefinition(
                service=grpc_value["service"],
                method=grpc_value["method"],
                descriptor_path=grpc_value.get("descriptor_path", "descriptor.pb"),
                generated=bool(grpc_value.get("generated", False)),
                response_wrapped=bool(grpc_value.get("response_wrapped", False)),
            )
            if grpc_value
            else None
        )
        metadata_fields = {
            "id",
            "task_type",
            "entrypoint",
            "io_type",
            "response_schema",
            "grpc",
            "num_cpus",
            "num_gpus",
        }
        return cls(
            id=value["id"],
            task_type=value["task_type"],
            entrypoint=value["entrypoint"],
            grpc=grpc,
            parameters={
                name: dict(schema)
                for name, schema in value.items()
                if name not in metadata_fields and isinstance(schema, Mapping)
            },
            response_schema=dict(value.get("response_schema", {})),
            io_type=tuple(value.get("io_type", ["rest"])),
            time_out=manifest_timeout(value),
        )


# Immutable service and revision IDs plus the complete artifact digest.
type RuntimeKey = tuple[str, str, str]


@dataclass(slots=True)
class LoadedVersion:
    key: RuntimeKey
    service: str
    revision: str
    module_prefix: str
    root: Path
    import_scope: ArtifactImportScope
    runners: dict[str, tuple[TaskType, Callable[..., Any]]]
    grpc_codecs: dict[str, GrpcCodec]
    descriptor_pool: descriptor_pool.DescriptorPool | None = None
    state: VersionState = "READY"
    inflight: int = 0
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


def _safe_token(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:20]


def _create_namespace(name: str, search_path: Path | None = None) -> None:
    if name in sys.modules:
        return
    module = types.ModuleType(name)
    module.__package__ = name
    module.__path__ = [] if search_path is None else [str(search_path)]
    module.__spec__ = importlib.machinery.ModuleSpec(name, loader=None, is_package=True)
    sys.modules[name] = module


def _validate_zip_member(member: zipfile.ZipInfo, destination: Path) -> None:
    target = (destination / member.filename).resolve()
    if destination.resolve() not in target.parents and target != destination.resolve():
        raise RuntimeLoadError(f"unsafe archive path: {member.filename}")
    file_mode = member.external_attr >> 16
    if file_mode & 0o170000 == 0o120000:
        raise RuntimeLoadError(f"symbolic links are not allowed: {member.filename}")


class VersionedRuntime:
    """Loads immutable service revisions into unique Python namespaces."""

    def __init__(
        self,
        cache_root: Path,
        max_io: int = 100,
        artifact_cache_root: Path | None = None,
        retain_extracted_on_unload: bool = False,
        invocation_log_max_bytes: int = 64 * 1024,
        invocation_log_chunk_bytes: int = 4 * 1024,
        capture_stderr: bool = True,
    ):
        self.cache_root = cache_root
        self.cache_root.mkdir(parents=True, exist_ok=True)
        self.artifact_cache = ArtifactArchiveCache(
            artifact_cache_root or cache_root.parent / "artifacts"
        )
        self.retain_extracted_on_unload = retain_extracted_on_unload
        self.invocation_log_max_bytes = invocation_log_max_bytes
        self.invocation_log_chunk_bytes = invocation_log_chunk_bytes
        self.capture_stderr = capture_stderr
        self._namespace = uuid.uuid4().hex
        self._versions: dict[RuntimeKey, LoadedVersion] = {}
        self._load_tasks: dict[RuntimeKey, asyncio.Task[LoadedVersion]] = {}
        self._registry_lock = asyncio.Lock()
        self._io_executor = ThreadPoolExecutor(max_workers=max_io)
        self._compute_executor = ThreadPoolExecutor(max_workers=1)

    async def ensure_loaded(
        self,
        service: str,
        revision: str,
        artifact_uri: str,
        artifact_digest: str,
        endpoints: list[EndpointDefinition],
        *,
        version_ids: tuple[str, str] | None = None,
    ) -> LoadedVersion:
        # Direct local callers may lack database IDs. Even then two distinct
        # artifacts must never share a load task or a live module.
        key = (*(version_ids or (service, revision)), _normalized_digest(artifact_digest))
        async with self._registry_lock:
            existing = self._versions.get(key)
            if existing is not None:
                return existing
            task = self._load_tasks.get(key)
            if task is None:
                task = asyncio.create_task(
                    self._load_and_register(key, service, revision, artifact_uri, endpoints)
                )
                self._load_tasks[key] = task
                # Observe errors even if all request waiters were cancelled.
                task.add_done_callback(lambda done: None if done.cancelled() else done.exception())

        # Loading is shared between requests and includes non-cancellable
        # thread work. A cancelled waiter must not abandon the imported modules
        # or cancel another request's initialization.
        return await asyncio.shield(task)

    async def _load_and_register(
        self,
        key: RuntimeKey,
        service: str,
        revision: str,
        artifact_uri: str,
        endpoints: list[EndpointDefinition],
    ) -> LoadedVersion:
        try:
            loaded = await asyncio.to_thread(
                self._load_version, key, service, revision, artifact_uri, endpoints,
            )
            async with self._registry_lock:
                self._versions[key] = loaded
            return loaded
        finally:
            async with self._registry_lock:
                if self._load_tasks.get(key) is asyncio.current_task():
                    self._load_tasks.pop(key, None)

    @execution_config(None, "")
    def _load_version(
        self,
        key: RuntimeKey,
        service: str,
        revision: str,
        artifact_uri: str,
        endpoints: list[EndpointDefinition],
    ) -> LoadedVersion:
        service_token, revision_token = _safe_token(key[0]), _safe_token(key[1])
        normalized_digest = key[2]
        version_root = self.cache_root / service_token / revision_token / normalized_digest
        digest_marker = version_root / ".pyscripts-artifact.sha256"
        reusable = (
            self.retain_extracted_on_unload
            and version_root.is_dir()
            and digest_marker.is_file()
            and digest_marker.read_text(encoding="ascii").strip() == normalized_digest
        )

        if not reusable:
            archive_path = self._obtain_artifact(artifact_uri, normalized_digest)
            if version_root.exists():
                shutil.rmtree(version_root)
            version_root.parent.mkdir(parents=True, exist_ok=True)
            temporary_root = Path(
                tempfile.mkdtemp(prefix=f".{revision_token}-", dir=version_root.parent)
            )
            try:
                with zipfile.ZipFile(archive_path) as archive:
                    for member in archive.infolist():
                        _validate_zip_member(member, temporary_root)
                    archive.extractall(temporary_root)
                (temporary_root / ".pyscripts-artifact.sha256").write_text(
                    normalized_digest,
                    encoding="ascii",
                )
                temporary_root.rename(version_root)
            except BaseException:
                shutil.rmtree(temporary_root, ignore_errors=True)
                raise

        root_namespace = "_pyscripts_runtime"
        # sys.modules is process-wide, even across independent local runtimes.
        service_namespace = f"{root_namespace}.s_{self._namespace}_{service_token}"
        module_prefix = f"{service_namespace}.r_{revision_token}_{normalized_digest}"
        _create_namespace(root_namespace)
        _create_namespace(service_namespace)
        _create_namespace(module_prefix, version_root)
        import_scope = ArtifactImportScope(
            module_prefix=module_prefix,
            local_roots=self._local_import_roots(version_root),
        )

        runners: dict[str, tuple[TaskType, Callable[..., Any]]] = {}
        scope_token = _artifact_import_scope.set(import_scope)
        try:
            for endpoint in endpoints:
                module_name, separator, attribute = endpoint.entrypoint.partition(":")
                if not separator:
                    raise RuntimeLoadError(
                        f"invalid entrypoint {endpoint.entrypoint!r}"
                    )
                module = importlib.import_module(f"{module_prefix}.{module_name}")
                runner = getattr(module, attribute, None)
                if runner is None or not callable(runner):
                    raise RuntimeLoadError(
                        f"entrypoint {endpoint.entrypoint!r} is not callable"
                    )
                if (
                    isinstance(runner, RemoteFunc)
                    and runner.task_type.value != endpoint.task_type
                ):
                    raise RuntimeLoadError(
                        f"Hook task type for {endpoint.id!r} does not match manifest"
                    )
                runners[endpoint.id] = (endpoint.task_type, runner)
            protobuf_pool, grpc_codecs = load_grpc_codecs(
                version_root,
                [
                    (endpoint.id, endpoint.grpc)
                    for endpoint in endpoints
                    if endpoint.grpc is not None
                ],
            )
        except BaseException:
            self._remove_modules(module_prefix)
            shutil.rmtree(version_root, ignore_errors=True)
            raise
        finally:
            _artifact_import_scope.reset(scope_token)

        return LoadedVersion(
            key=key,
            service=service,
            revision=revision,
            module_prefix=module_prefix,
            root=version_root,
            import_scope=import_scope,
            runners=runners,
            grpc_codecs=grpc_codecs,
            descriptor_pool=protobuf_pool,
        )

    def _obtain_artifact(self, artifact_uri: str, expected_digest: str) -> Path:
        return self.artifact_cache.obtain(artifact_uri, expected_digest)

    async def execute(
        self,
        service: str,
        revision: str,
        endpoint_id: str,
        context: Mapping[str, Any],
        params: Mapping[str, Any],
        *,
        artifact_uri: str,
        artifact_digest: str,
        endpoints: list[EndpointDefinition],
        capture: bool = False,
        remote_call_backend: RemoteCallBackend | None = None,
        config_snapshot: ConfigSnapshot | None = None,
        version_ids: tuple[str, str] | None = None,
    ) -> Any:
        loaded = await self.ensure_loaded(
            service,
            revision,
            artifact_uri,
            artifact_digest,
            endpoints,
            version_ids=version_ids,
        )
        async with loaded.lock:
            if loaded.state != "READY":
                raise VersionDrainingError(f"{service}@{revision} is draining")
            runner_info = loaded.runners.get(endpoint_id)
            if runner_info is None:
                raise RuntimeLoadError(f"unknown endpoint: {endpoint_id}")
            loaded.inflight += 1

        task_type, runner = runner_info
        scope_token = _artifact_import_scope.set(loaded.import_scope)
        try:
            invoke = self._invoke_runner_captured if capture else self._invoke_runner
            backend_scope = (
                use_remote_call_backend(remote_call_backend)
                if remote_call_backend is not None
                else nullcontext()
            )
            with backend_scope, execution_config(config_snapshot, loaded.module_prefix):
                result = await invoke(
                    task_type,
                    runner,
                    dict(context),
                    keyword_arguments=dict(params),
                )
                if isinstance(result, ExecutionOutcome):
                    result = sanitize(result, config_snapshot)
                if context.get("_async_task") and isinstance(result, ExecutionOutcome):
                    endpoint = next(item for item in endpoints if item.id == endpoint_id)
                    return task_result(result, endpoint, context, loaded.grpc_codecs.get(endpoint_id))
                return result
        finally:
            _artifact_import_scope.reset(scope_token)
            await self._release(loaded)

    async def execute_grpc(
        self,
        service: str,
        revision: str,
        endpoint_id: str,
        context: Mapping[str, Any],
        payload: bytes,
        *,
        artifact_uri: str,
        artifact_digest: str,
        endpoints: list[EndpointDefinition],
        capture: bool = False,
        remote_call_backend: RemoteCallBackend | None = None,
        config_snapshot: ConfigSnapshot | None = None,
        version_ids: tuple[str, str] | None = None,
    ) -> bytes | ExecutionOutcome:
        loaded = await self.ensure_loaded(
            service,
            revision,
            artifact_uri,
            artifact_digest,
            endpoints,
            version_ids=version_ids,
        )
        endpoint = next((item for item in endpoints if item.id == endpoint_id), None)
        if endpoint is None or endpoint.grpc is None:
            raise RuntimeLoadError(f"unknown gRPC endpoint: {endpoint_id}")
        async with loaded.lock:
            if loaded.state != "READY":
                raise VersionDrainingError(f"{service}@{revision} is draining")
            runner_info = loaded.runners.get(endpoint_id)
            codec = loaded.grpc_codecs.get(endpoint_id)
            if runner_info is None or codec is None:
                raise RuntimeLoadError(f"unknown gRPC endpoint: {endpoint_id}")
            loaded.inflight += 1

        task_type, runner = runner_info
        scope_token = _artifact_import_scope.set(loaded.import_scope)
        try:
            try:
                request = codec.parse_request(payload)
                if endpoint.grpc.generated:
                    arguments = generated_request_arguments(request, endpoint.parameters)
            except Exception:
                if context.get("_async_task"):
                    return ExecutionOutcome(False, error_type="INVALID_PAYLOAD")
                raise
            invoke = self._invoke_runner_captured if capture else self._invoke_runner
            backend_scope = (
                use_remote_call_backend(remote_call_backend)
                if remote_call_backend is not None
                else nullcontext()
            )
            with backend_scope, execution_config(config_snapshot, loaded.module_prefix):
                if endpoint.grpc.generated:
                    result = await invoke(
                        task_type,
                        runner,
                        dict(context),
                        keyword_arguments=arguments,
                    )
                else:
                    result = await invoke(
                        task_type,
                        runner,
                        dict(context),
                        positional_arguments=(request,),
                    )
            if isinstance(result, ExecutionOutcome):
                result = sanitize(result, config_snapshot)
                if context.get("_async_task"):
                    return task_result(result, endpoint, context, codec)
                if not endpoint.grpc.generated:
                    return result.with_value(codec.serialize_response(result.value)) if result.succeeded else result
                return result.with_value(grpc_result(result, endpoint, context, codec))
            if endpoint.grpc.generated:
                result = generated_response_value(
                    result,
                    endpoint.response_schema,
                    wrapped=endpoint.grpc.response_wrapped,
                    execution=(
                        _generated_execution_metadata(context)
                        if endpoint.grpc.generated
                        else None
                    ),
                )
            return codec.serialize_response(result)
        finally:
            _artifact_import_scope.reset(scope_token)
            await self._release(loaded)

    async def _invoke_runner(
        self,
        task_type: TaskType,
        runner: Callable[..., Any],
        context: dict[str, Any],
        *,
        positional_arguments: tuple[Any, ...] = (),
        keyword_arguments: dict[str, Any] | None = None,
    ) -> Any:
        kwargs = keyword_arguments or {}
        prefix = (context,) if self._declares_context(runner) else ()
        args = (*prefix, *positional_arguments)
        if task_type == "io" and (
            inspect.iscoroutinefunction(runner) or isinstance(runner, RemoteFunc)
        ):
            result = runner(*args, **kwargs)
            if inspect.isawaitable(result):
                return await result
            raise RuntimeLoadError("IO Hook endpoint did not return an awaitable")
        if task_type == "compute" and inspect.iscoroutinefunction(runner):
            raise RuntimeLoadError("Compute endpoint must use a synchronous function")
        loop = asyncio.get_running_loop()
        executor = self._io_executor if task_type == "io" else self._compute_executor
        context_copy = contextvars.copy_context()
        result = await loop.run_in_executor(
            executor,
            context_copy.run,
            lambda: runner(*args, **kwargs),
        )
        if inspect.isawaitable(result):
            raise RuntimeLoadError(
                "Compute endpoint returned an awaitable; use async def for IO"
            )
        return result

    async def _invoke_runner_captured(
        self,
        task_type: TaskType,
        runner: Callable[..., Any],
        context: dict[str, Any],
        *,
        positional_arguments: tuple[Any, ...] = (),
        keyword_arguments: dict[str, Any] | None = None,
    ) -> ExecutionOutcome:
        context.pop("_async_task", None)
        if "request_id" in context:
            context["task_id"] = context["request_id"]
        limit = self.invocation_log_max_bytes
        with capture_output(
            max_bytes=limit,
            chunk_bytes=self.invocation_log_chunk_bytes,
            capture_stderr=self.capture_stderr,
        ) as output:
            try:
                value = await self._invoke_runner(
                    task_type,
                    runner,
                    context,
                    positional_arguments=positional_arguments,
                    keyword_arguments=keyword_arguments,
                )
            except asyncio.CancelledError:
                raise
            except BaseException as error:  # noqa: BLE001 - isolate user hook errors
                return ExecutionOutcome.failure(error, output)
            return ExecutionOutcome.success(value, output)

    @staticmethod
    def _declares_context(runner: Callable[..., Any]) -> bool:
        try:
            parameters = tuple(inspect.signature(runner).parameters.values())
        except (TypeError, ValueError):
            return False
        return bool(
            parameters
            and parameters[0].name == "context"
            and parameters[0].kind
            in {
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
            }
        )

    async def _release(self, loaded: LoadedVersion) -> None:
        should_unload = False
        async with loaded.lock:
            loaded.inflight -= 1
            should_unload = loaded.state == "DRAINING" and loaded.inflight == 0
        if should_unload:
            await self._unload(loaded)

    async def drain(
        self,
        service: str,
        revision: str,
        *,
        version_ids: tuple[str, str] | None = None,
        artifact_digest: str | None = None,
    ) -> bool:
        digest = _normalized_digest(artifact_digest) if artifact_digest is not None else None
        identity = version_ids or (service, revision)
        async with self._registry_lock:
            matches = [
                loaded for key, loaded in self._versions.items()
                if key[:2] == identity and (digest is None or key[2] == digest)
            ]
        drained = True
        for loaded in matches:
            async with loaded.lock:
                loaded.state = "DRAINING"
                can_unload = loaded.inflight == 0
            if can_unload:
                await self._unload(loaded)
            else:
                drained = False
        return drained

    async def _unload(self, loaded: LoadedVersion) -> None:
        async with self._registry_lock:
            if self._versions.get(loaded.key) is not loaded:
                return
            del self._versions[loaded.key]
            loaded.runners.clear()
            loaded.grpc_codecs.clear()
            loaded.descriptor_pool = None
            self._remove_modules(loaded.module_prefix)
            if self.retain_extracted_on_unload:
                return
            # Detach the exact directory before a concurrent reload can reuse it.
            retired = loaded.root.with_name(f".retired-{uuid.uuid4().hex}")
            try:
                loaded.root.rename(retired)
            except FileNotFoundError:
                return
        await asyncio.to_thread(shutil.rmtree, retired, True)

    @staticmethod
    def _remove_modules(prefix: str) -> None:
        for module_name in list(sys.modules):
            if module_name == prefix or module_name.startswith(f"{prefix}."):
                sys.modules.pop(module_name, None)

    @staticmethod
    def _local_import_roots(root: Path) -> frozenset[str]:
        names: set[str] = set()
        for child in root.iterdir():
            if child.name.startswith("."):
                continue
            if child.is_file() and child.suffix == ".py" and child.stem.isidentifier():
                names.add(child.stem)
            elif child.is_dir() and child.name.isidentifier():
                names.add(child.name)
        return frozenset(names)

    async def status(self) -> dict[str, Any]:
        async with self._registry_lock:
            versions = list(self._versions.values())
        return {
            "versions": [
                {
                    "service": item.service,
                    "revision": item.revision,
                    "state": item.state,
                    "inflight": item.inflight,
                }
                for item in versions
            ]
        }


def _generated_execution_metadata(
    context: Mapping[str, Any],
    outcome: ExecutionOutcome | None = None,
) -> dict[str, Any]:
    error = ""
    if outcome is not None and not outcome.succeeded:
        error = ": ".join(
            part
            for part in (outcome.error_type, outcome.error_message)
            if part
        )[:4000]
    logs = outcome.logs if outcome is not None else ()
    return {
        "request_id": str(context.get("request_id", "")),
        "service": str(context.get("service", "")),
        "revision": str(context.get("revision", "")),
        "endpoint": str(context.get("endpoint", "")),
        "status": (
            "PYSCRIPTS_EXECUTION_STATUS_FAILED"
            if outcome is not None and not outcome.succeeded
            else "PYSCRIPTS_EXECUTION_STATUS_SUCCEEDED"
        ),
        "error": error_summary(error) or "",
        "logs": [
            {
                "sequence": chunk.sequence,
                "stream": f"PYSCRIPTS_LOG_STREAM_{chunk.stream}",
                "content": chunk.content,
                "emitted_at": chunk.emitted_at.isoformat().replace("+00:00", "Z"),
            }
            for chunk in logs
        ],
        "log_bytes": outcome.log_bytes if outcome is not None else 0,
        "logs_truncated": outcome.logs_truncated if outcome is not None else False,
    }


@dataclass(frozen=True, slots=True)
class TaskResult:
    payloads: dict[str, bytes] = field(repr=False)
    errors: dict[str, str]



def grpc_result(outcome, endpoint, context, codec):
    execution = _generated_execution_metadata(context, outcome)
    if not outcome.succeeded and outcome.traceback:
        # Preserve the published business descriptor. Detail is an additional
        # stderr diagnostic with its own 16 KiB budget.
        execution["logs"].append({
            "sequence": len(outcome.logs), "stream": "PYSCRIPTS_LOG_STREAM_STDERR",
            "content": outcome.traceback, "emitted_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        })
        execution["log_bytes"] += len(outcome.traceback.encode())
    response = generated_response_value(
        outcome.value, endpoint.response_schema,
        wrapped=endpoint.grpc.response_wrapped, execution=execution,
    ) if outcome.succeeded else {"execution": execution}
    return codec.serialize_response(response)


def rest_result(outcome, endpoint, context):
    result = None
    if outcome.succeeded:
        try:
            result = encode_value(outcome.value, endpoint.response_schema)
        except ContractValidationError as exc:
            outcome = replace(outcome, succeeded=False, value=None,
                              error_type="ContractValidationError", error_message=error_summary(str(exc)))
    error = None if outcome.succeeded else (
        error_summary(": ".join(filter(None, (outcome.error_type, outcome.error_message)))) or "script execution failed"
    )
    return {
        "request_id": context["request_id"],
        "service": context["service"],
        "revision": context["revision"],
        "status": "SUCCEEDED" if outcome.succeeded else "FAILED",
        "result": result,
        "error": error,
        "error_detail": outcome.traceback,
        "logs": [
            {"sequence": c.sequence, "stream": c.stream, "content": c.content,
             "emitted_at": c.emitted_at.isoformat().replace("+00:00", "Z")}
            for c in outcome.logs
        ],
        "log_bytes": outcome.log_bytes,
        "logs_truncated": outcome.logs_truncated,
    }


def task_result(outcome, endpoint, context, codec) -> ExecutionOutcome:
    """Serialize once per declared channel while the pinned codec is loaded."""
    payloads, errors = {}, {}
    if "rest" in endpoint.io_type:
        try:
            body = rest_result(outcome, endpoint, context)
            if outcome.succeeded and body["status"] == "FAILED":
                errors["REST"] = "RESULT_ENCODING_FAILED"
            else:
                body["task_id"] = body["request_id"]
                body["endpoint"] = endpoint.id
                payloads["REST"] = json.dumps(body, allow_nan=False, ensure_ascii=False,
                                              separators=(",", ":")).encode()
        except Exception:  # noqa: BLE001 - isolate independent wire encoders
            errors["REST"] = "RESULT_ENCODING_FAILED"
    if "grpc" in endpoint.io_type:
        try:
            payloads["GRPC"] = grpc_result(outcome, endpoint, context, codec)
        except Exception:  # noqa: BLE001 - isolate independent wire encoders
            errors["GRPC"] = "RESULT_ENCODING_FAILED"
    if not payloads and errors and outcome.succeeded:
        # A contract violation may follow a successful side effect. Return
        # diagnostics using the same wire type, without invoking the Hook again.
        failed = replace(outcome, succeeded=False, value=None,
                         error_type="RESULT_ENCODING_FAILED",
                         error_message="Hook result does not match its response schema")
        return task_result(failed, endpoint, context, codec)
    # Log and traceback bytes are already included in each encoded result.
    return replace(outcome, value=TaskResult(payloads, errors), logs=(), traceback=None)
