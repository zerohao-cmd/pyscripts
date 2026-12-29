from __future__ import annotations

import re
import uuid
from datetime import datetime
from typing import Any, Literal
from urllib.parse import urlsplit, urlunsplit

from packaging.requirements import InvalidRequirement, Requirement
from packaging.specifiers import InvalidSpecifier, SpecifierSet
from packaging.version import InvalidVersion, Version
from pydantic import (
    AliasChoices,
    BaseModel,
    Field,
    computed_field,
    field_validator,
    model_validator,
)
from sc_hook._config import MAX_FIELDS, check_schema, check_values

from pyscripts.runtime.target import manifest_timeout

SERVICE_NAME = re.compile(r"^[a-z][a-z0-9_-]{1,63}$")
PROTO_FULL_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)+$")
PROTO_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
RUNTIME_LABEL_NAME = re.compile(r"^[a-z][a-z0-9_-]{1,63}$")
IMPORT_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_.]*$")
RUNTIME_PROFILE_REF = re.compile(
    r"^[a-z][a-z0-9_-]{1,63}(?:@(?:latest|v[1-9][0-9]*))?$"
)
ENDPOINT_ID = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]{0,127}$")
ENTRYPOINT = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*"
    r":[A-Za-z_][A-Za-z0-9_]*$"
)


def validate_git_http_url(value: str) -> str:
    url = value.strip()
    message = "git_url must be a valid HTTP or HTTPS Git repository URL"
    if not url or any(
        character.isspace() or ord(character) < 32 or ord(character) == 127
        for character in url
    ):
        raise ValueError(message)
    try:
        parsed = urlsplit(url)
        port = parsed.port
        if (
            parsed.scheme not in {"http", "https"}
            or not parsed.hostname
            or "\\" in parsed.netloc
            or parsed.fragment
            or port == 0
        ):
            raise ValueError(message)
    except ValueError as error:
        raise ValueError(message) from error
    return url


def validate_git_branch_name(value: str) -> str:
    branch = value.strip()
    invalid_character = any(
        character.isspace()
        or ord(character) < 32
        or character in "~^:?*[\\"
        for character in branch
    )
    invalid_component = any(
        not component
        or component.startswith(".")
        or component.endswith(".lock")
        for component in branch.split("/")
    )
    if (
        not branch
        or branch == "@"
        or len(branch) > 255
        or branch.startswith("-")
        or branch.endswith(("/", "."))
        or ".." in branch
        or "@{" in branch
        or invalid_character
        or invalid_component
    ):
        raise ValueError("git_branch must be a valid Git branch name")
    return branch


class CreateServiceRequest(BaseModel):
    name: str
    git_url: str
    git_branch: str | None = None
    tracking_mode: Literal["manual", "poll", "webhook"] = "manual"
    check_interval_seconds: int | None = Field(default=None, ge=10)

    @field_validator("git_url")
    @classmethod
    def validate_git_url(cls, value: str) -> str:
        return validate_git_http_url(value)

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        if not SERVICE_NAME.fullmatch(value):
            raise ValueError("use 2-64 lowercase letters, digits, '_' or '-'")
        return value

    @field_validator("git_branch")
    @classmethod
    def validate_git_branch(cls, value: str | None) -> str | None:
        return None if value is None else validate_git_branch_name(value)

    @model_validator(mode="after")
    def validate_tracking_interval(self) -> CreateServiceRequest:
        if self.tracking_mode == "poll" and self.check_interval_seconds is None:
            raise ValueError(
                "check_interval_seconds is required when tracking_mode is 'poll'"
            )
        if self.tracking_mode != "poll" and self.check_interval_seconds is not None:
            raise ValueError(
                "check_interval_seconds is only valid when tracking_mode is 'poll'"
            )
        return self


class UpdateServiceRequest(BaseModel):
    git_url: str | None = Field(default=None, min_length=1)
    git_branch: str | None = None
    tracking_mode: Literal["manual", "poll", "webhook"] | None = None
    check_interval_seconds: int | None = Field(default=None, ge=10)

    model_config = {"extra": "forbid"}

    @field_validator("git_url")
    @classmethod
    def validate_git_url(cls, value: str | None) -> str:
        if value is None:
            raise ValueError("git_url cannot be null")
        return validate_git_http_url(value)

    @field_validator("git_branch")
    @classmethod
    def validate_git_branch(cls, value: str | None) -> str | None:
        return None if value is None else validate_git_branch_name(value)

    @model_validator(mode="after")
    def require_changes(self) -> UpdateServiceRequest:
        if not self.model_fields_set:
            raise ValueError("at least one service property must be provided")
        return self


class UpdateEndpointInvocationPolicyRequest(BaseModel):
    retention_count: int = Field(ge=1, le=10_000)

    model_config = {"extra": "forbid"}


class EndpointInvocationPolicyResponse(BaseModel):
    service_id: uuid.UUID
    endpoint_id: str
    retention_count: int
    updated_at: datetime

    model_config = {"from_attributes": True}


class GrpcEndpointSpec(BaseModel):
    """Native unary gRPC route metadata for one script endpoint."""

    service: str
    method: str
    descriptor_path: str = "descriptor.pb"
    generated: bool = False
    response_wrapped: bool = False

    model_config = {"extra": "forbid"}

    @field_validator("service")
    @classmethod
    def validate_service(cls, value: str) -> str:
        if not PROTO_FULL_NAME.fullmatch(value):
            raise ValueError("grpc service must be a fully-qualified protobuf name")
        return value

    @field_validator("method")
    @classmethod
    def validate_method(cls, value: str) -> str:
        if not PROTO_IDENTIFIER.fullmatch(value):
            raise ValueError("grpc method must be a protobuf identifier")
        return value

    @field_validator("descriptor_path")
    @classmethod
    def validate_descriptor_path(cls, value: str) -> str:
        normalized = value.replace("\\", "/")
        parts = normalized.split("/")
        if not normalized or normalized.startswith("/") or ".." in parts:
            raise ValueError("descriptor_path must be a safe artifact-relative path")
        return normalized

    @property
    def method_path(self) -> str:
        return f"/{self.service}/{self.method}"


class EndpointSpec(BaseModel):
    id: str
    task_type: Literal["io", "compute"]
    entrypoint: str
    io_type: list[Literal["rest", "grpc", "inner", "service"]] = Field(
        default_factory=lambda: ["rest"], min_length=1
    )
    parameters: dict[str, dict[str, Any]] = Field(default_factory=dict)
    # Python binding metadata travels separately from the flat public wire schema.
    service_signature: dict[str, list[str]] | None = None
    response_schema: dict[str, Any] = Field(default_factory=dict)
    grpc: GrpcEndpointSpec | None = None
    num_cpus: float | None = Field(default=None, gt=0)
    num_gpus: float | None = Field(default=None, ge=0)
    time_out: float | None = Field(default=None, gt=0, strict=True, allow_inf_nan=False)

    model_config = {"extra": "forbid"}

    @field_validator("id")
    @classmethod
    def validate_id(cls, value: str) -> str:
        if not ENDPOINT_ID.fullmatch(value):
            raise ValueError(
                "endpoint id must start with a letter or '_' and contain only "
                "letters, digits, '_' or '-'"
            )
        return value

    @field_validator("entrypoint")
    @classmethod
    def validate_entrypoint(cls, value: str) -> str:
        if not ENTRYPOINT.fullmatch(value):
            raise ValueError("entrypoint must use 'package.module:function'")
        return value

    @field_validator("io_type")
    @classmethod
    def unique_io_types(
        cls, values: list[Literal["rest", "grpc", "inner", "service"]]
    ) -> list[Literal["rest", "grpc", "inner", "service"]]:
        if len(values) != len(set(values)):
            raise ValueError("io_type values must be unique")
        return values

    @model_validator(mode="after")
    def compute_resources_only(self) -> EndpointSpec:
        if self.grpc is not None and "io_type" not in self.model_fields_set:
            self.io_type = ["grpc"]
        if self.task_type != "compute" and (
            self.num_cpus is not None or self.num_gpus is not None
        ):
            raise ValueError("num_cpus and num_gpus are only valid for compute tasks")
        return self

    @property
    def request_schema(self) -> dict[str, Any]:
        """Return the internal HTTP object schema for the flat parameters."""

        return {
            "type": "Struct",
            "required": list(self.parameters),
            "additionalProperties": False,
            "properties": self.parameters,
        }

    @classmethod
    def from_manifest(cls, value: dict[str, Any]) -> EndpointSpec:
        metadata_fields = {
            "id",
            "task_type",
            "entrypoint",
            "io_type",
            "response_schema",
            "grpc",
            "num_cpus",
            "num_gpus",
            "$time_out",
        }
        if not isinstance(value.get("time_out"), dict):
            metadata_fields.add("time_out")
        return cls.model_validate(
            {
                **{
                    name: item
                    for name, item in value.items()
                    if name in metadata_fields and name != "$time_out"
                },
                "time_out": manifest_timeout(value),
                "parameters": {
                    name: item
                    for name, item in value.items()
                    if name not in metadata_fields
                },
            }
        )

    def to_manifest(self) -> dict[str, Any]:
        """Serialize endpoint metadata with function parameters kept flat."""

        manifest = self.model_dump(
            mode="json",
            exclude={"parameters", "service_signature"},
            exclude_none=True,
        )
        # Use a non-identifier key only when an existing business parameter
        # occupies the metadata name in the flat wire manifest.
        if "time_out" in self.parameters and "time_out" in manifest:
            manifest["$time_out"] = manifest.pop("time_out")
        manifest.update(self.parameters)
        return manifest


class GrpcContractSpec(BaseModel):
    version: str
    proto_root: str = "proto"
    # Accepted only so historical manifests remain readable. Proto publication
    # no longer builds or names a Python distribution.
    package_name: str | None = None

    model_config = {"extra": "forbid"}

    @field_validator("version")
    @classmethod
    def validate_version(cls, value: str) -> str:
        try:
            normalized = str(Version(value))
        except InvalidVersion as error:
            raise ValueError(
                "contract version must be a valid Python package version"
            ) from error
        return normalized

    @field_validator("proto_root")
    @classmethod
    def validate_proto_root(cls, value: str) -> str:
        normalized = value.replace("\\", "/").strip("/")
        if not normalized or ".." in normalized.split("/"):
            raise ValueError("proto_root must be a safe artifact-relative directory")
        return normalized

    @field_validator("package_name")
    @classmethod
    def validate_package_name(cls, value: str | None) -> str | None:
        if value is not None and not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", value):
            raise ValueError("package_name is not a valid Python distribution name")
        return value


class CreateRevisionRequest(BaseModel):
    revision: str = Field(min_length=1, max_length=128)
    artifact_uri: str
    artifact_digest: str = Field(min_length=16, max_length=128)

    model_config = {"extra": "forbid"}


def validate_config_schema(declaration: str | None, schema: dict) -> None:
    """Protocol 1 uses bare fields. Protocol 2 qualifies every field by its class."""
    if not 1 <= len(schema) <= MAX_FIELDS:
        raise ValueError(f"config must have 1 to {MAX_FIELDS} fields per service")
    groups: dict[str, dict[str, str]] = {}
    for key, spec in schema.items():
        if not isinstance(spec, dict) or set(spec) != {"type"}:
            raise ValueError("invalid config field declaration")
        if declaration is not None:
            owner, name = declaration, key
        else:
            owner, _, name = key.rpartition(".")
        if not ENTRYPOINT.fullmatch(owner):
            raise ValueError("config must be a module-level class")
        groups.setdefault(owner, {})[name] = spec["type"]
    if declaration is None and len(groups) < 2:
        raise ValueError("qualified config fields require multiple classes")
    for group in groups.values():
        check_schema(group)


class RevisionInterfaceSpec(BaseModel):
    endpoints: list[EndpointSpec] = Field(min_length=1)
    grpc_contract: GrpcContractSpec | None = None
    config_class: str | None = None
    config_schema: dict[str, dict[str, Literal["str", "int"]]] = Field(
        default_factory=dict
    )
    runtime_profile: str
    requires_python: str
    dependencies: list[str] = Field(default_factory=list)

    model_config = {"extra": "forbid"}

    @field_validator("runtime_profile")
    @classmethod
    def validate_runtime_profile(cls, value: str) -> str:
        if not RUNTIME_PROFILE_REF.fullmatch(value):
            raise ValueError(
                "runtime label must use '<label>', '<label>@latest', or "
                "'<label>@v<version>'"
            )
        return value

    @field_validator("requires_python")
    @classmethod
    def validate_requires_python(cls, value: str) -> str:
        try:
            SpecifierSet(value)
        except InvalidSpecifier as error:
            raise ValueError("project.requires-python is not valid") from error
        return value

    @field_validator("dependencies")
    @classmethod
    def validate_project_dependencies(cls, values: list[str]) -> list[str]:
        for value in values:
            try:
                Requirement(value)
            except InvalidRequirement as error:
                raise ValueError(f"invalid project dependency: {value}") from error
        return values

    @field_validator("endpoints")
    @classmethod
    def unique_endpoint_ids(cls, endpoints: list[EndpointSpec]) -> list[EndpointSpec]:
        ids = [endpoint.id for endpoint in endpoints]
        if len(ids) != len(set(ids)):
            raise ValueError("endpoint ids must be unique within a revision")
        method_paths = [
            endpoint.grpc.method_path for endpoint in endpoints if endpoint.grpc
        ]
        if len(method_paths) != len(set(method_paths)):
            raise ValueError("gRPC method paths must be unique within a revision")
        return endpoints

    @model_validator(mode="after")
    def require_contract_for_grpc(self) -> RevisionInterfaceSpec:
        if self.config_class is not None or self.config_schema:
            validate_config_schema(self.config_class, self.config_schema)
            # Reject declarations that cannot fit even the smallest production
            # snapshot. Use the same canonical encoder as the save endpoint.
            kinds = {key: spec["type"] for key, spec in self.config_schema.items()}
            check_values(kinds, {key: 0 if kind == "int" else "" for key, kind in kinds.items()})
        legacy_grpc = [endpoint for endpoint in self.endpoints if endpoint.grpc]
        generated_grpc = [
            endpoint
            for endpoint in self.endpoints
            if "grpc" in endpoint.io_type and endpoint.grpc is None
        ]
        if legacy_grpc and generated_grpc:
            raise ValueError(
                "legacy grpc metadata cannot be mixed with generated grpc endpoints"
            )
        if legacy_grpc and self.grpc_contract is None:
            raise ValueError(
                "grpc_contract is required when gRPC endpoints are declared"
            )
        if generated_grpc and self.grpc_contract is not None:
            raise ValueError(
                "grpc_contract is generated automatically when io_type contains grpc"
            )
        missing_responses = [
            endpoint.id
            for endpoint in generated_grpc
            if not endpoint.response_schema
        ]
        if missing_responses:
            raise ValueError(
                "generated gRPC endpoints require response_schema: "
                + ", ".join(missing_responses)
            )
        descriptor_paths = {
            endpoint.grpc.descriptor_path
            for endpoint in legacy_grpc
            if endpoint.grpc is not None
        }
        if len(descriptor_paths) > 1:
            raise ValueError(
                "all gRPC endpoints in a revision must share one descriptor"
            )
        return self


class ResolvedRevisionRequest(CreateRevisionRequest):
    endpoints: list[EndpointSpec] = Field(min_length=1)
    grpc_contract: GrpcContractSpec | None = None
    config_class: str | None = None
    config_schema: dict[str, dict[str, Literal["str", "int"]]] = Field(
        default_factory=dict
    )
    runtime_profile: str
    requires_python: str
    dependencies: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_resolved_interface(self) -> ResolvedRevisionRequest:
        RevisionInterfaceSpec(
            endpoints=self.endpoints,
            grpc_contract=self.grpc_contract,
            config_class=self.config_class,
            config_schema=self.config_schema,
            runtime_profile=self.runtime_profile,
            requires_python=self.requires_python,
            dependencies=self.dependencies,
        )
        return self


class RuntimeProfileSpecRequest(BaseModel):
    python_version: str = Field(default="3.12", pattern=r"^\d+\.\d+$")
    worker_pool: str = Field(
        default="default",
        min_length=1,
        max_length=64,
        validation_alias=AliasChoices("worker_pool", "node_pool"),
    )
    dependencies: list[str] = Field(default_factory=list, max_length=256)
    import_checks: list[str] = Field(default_factory=list, max_length=128)
    pip_source: Literal["default", "private", "custom"] = "default"
    pip_index_url: str | None = Field(default=None, max_length=2048)

    @model_validator(mode="after")
    def validate_pip_index(self) -> RuntimeProfileSpecRequest:
        if self.pip_source != "custom":
            if self.pip_index_url is not None:
                raise ValueError("pip_index_url requires pip_source='custom'")
            return self
        if not self.pip_index_url:
            raise ValueError("custom PyPI source requires pip_index_url")
        value = self.pip_index_url.strip()
        if any(character.isspace() or ord(character) < 32 for character in value):
            raise ValueError("pip_index_url must not contain whitespace")
        try:
            parsed = urlsplit(value)
            hostname = parsed.hostname
            _ = parsed.port  # urlsplit defers invalid port errors until access.
        except ValueError as error:
            raise ValueError("pip_index_url is not a valid URL") from error
        if (
            parsed.scheme not in {"http", "https"}
            or not hostname
            or parsed.username is not None
            or parsed.password is not None
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError(
                "pip_index_url must be an HTTP(S) URL without credentials, query or fragment"
            )
        path = parsed.path.rstrip("/")
        if not path.endswith(("/simple", "/+simple")):
            path += "/simple"
        self.pip_index_url = urlunsplit(
            (parsed.scheme, parsed.netloc, path + "/", "", "")
        )
        return self

    @field_validator("dependencies")
    @classmethod
    def validate_dependencies(cls, values: list[str]) -> list[str]:
        normalized: list[str] = []
        names: set[str] = set()
        for value in values:
            try:
                requirement = Requirement(value.strip())
            except InvalidRequirement as error:
                raise ValueError(f"invalid dependency {value!r}") from error
            if requirement.name.lower() in names:
                raise ValueError(f"duplicate dependency {requirement.name!r}")
            names.add(requirement.name.lower())
            if requirement.url:
                if "#sha256=" not in requirement.url:
                    raise ValueError("URL dependencies must include a sha256 fragment")
            elif not any(
                item.operator in {"==", "==="} and "*" not in item.version
                for item in requirement.specifier
            ):
                raise ValueError(
                    f"dependency {requirement.name!r} must pin an exact version"
                )
            normalized.append(str(requirement))
        return sorted(normalized, key=str.lower)

    @field_validator("import_checks")
    @classmethod
    def validate_import_checks(cls, values: list[str]) -> list[str]:
        if any(not IMPORT_NAME.fullmatch(value) for value in values):
            raise ValueError("import checks must contain Python module names")
        return sorted(set(values))


class CreateRuntimeLabelRequest(RuntimeProfileSpecRequest):
    name: str

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        if not RUNTIME_LABEL_NAME.fullmatch(value):
            raise ValueError("use 2-64 lowercase letters, digits, '_' or '-'")
        return value


class CreateRuntimeProfileVersionRequest(RuntimeProfileSpecRequest):
    pass


class RuntimeProfileVersionResponse(BaseModel):
    id: uuid.UUID
    label_id: uuid.UUID
    label_name: str
    version: int
    profile_ref: str
    python_version: str
    worker_pool: str
    pip_source: str
    pip_index_url: str | None
    requested_dependencies: list[str]
    resolved_dependencies: dict[str, str]
    import_checks: list[str]
    environment_digest: str | None
    status: str
    error: str | None
    validation_result: dict[str, Any]
    reference_count: int = 0
    created_at: datetime
    validated_at: datetime | None
    retired_at: datetime | None


class RuntimeLabelResponse(BaseModel):
    id: uuid.UUID
    name: str
    active_version_id: uuid.UUID | None
    created_at: datetime
    versions: list[RuntimeProfileVersionResponse]


class WorkerPoolResponse(BaseModel):
    name: str
    label_key: str
    node_count: int
    source: Literal["KUBERAY", "RAY", "CONFIG"]
    mutable: Literal[False] = False


class ActorInstanceStatusResponse(BaseModel):
    replica: int
    name: str
    tier: Literal["HOT", "WARM", "DRAINING"]
    state: str
    active_io: int
    max_io: int
    reserved_leases: int
    running_leases: int
    idle_for_seconds: float


class ActorPoolStatusResponse(BaseModel):
    environment_digest: str
    runtime_profile: str
    worker_pool: str
    temperature: Literal["COLD", "WARM", "HOT"]
    desired_actors: int
    total_actors: int
    ready_actors: int
    creating_actors: int
    hot_actors: int
    warm_actors: int
    draining_actors: int
    active_io: int
    reserved_leases: int
    running_leases: int
    request_rate_per_second: float
    average_duration_seconds: float
    last_request_ago_seconds: float | None
    target_io_capacity: int
    max_io_capacity: int
    actors: list[ActorInstanceStatusResponse]


class ServiceResponse(BaseModel):
    id: uuid.UUID
    name: str
    git_url: str
    git_branch: str | None
    tracking_mode: str
    check_interval_seconds: int | None
    status: str
    active_revision_id: uuid.UUID | None
    active_config_version_id: uuid.UUID | None = None
    active_config_version: int | None = None
    config_pending: bool = False
    webhook_enabled: bool = False
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class RevisionResponse(BaseModel):
    config_status: Literal["NOT_REQUIRED", "PENDING", "REMOVAL_PENDING", "COMPLETE"] = (
        "NOT_REQUIRED"
    )
    missing_fields: list[str] = Field(default_factory=list)
    can_activate: bool = False
    id: uuid.UUID
    service_id: uuid.UUID
    revision: str
    runtime_profile: str
    status: str

    model_config = {"from_attributes": True}


class RevisionDetailResponse(RevisionResponse):
    incompatible_sdk_constraint: str | None = None
    artifact_uri: str
    artifact_digest: str
    endpoints: list[dict[str, Any]]
    created_at: datetime
    activated_at: datetime | None


class ServiceDetailResponse(ServiceResponse):
    invocation_timeout_seconds: float
    revision_count: int
    active_revision: RevisionDetailResponse | None
    endpoints: list[dict[str, Any]]


class WebhookConfigResponse(BaseModel):
    enabled: bool
    url: str | None = None
    configured_at: datetime | None = None


class InvocationListItemResponse(BaseModel):
    async_task: bool = False
    needs_reconciliation: bool = False
    reconciled_at: datetime | None = None
    reconciled_by: str | None = None
    config_version_id: uuid.UUID | None = None
    config_version: int | None = None
    id: uuid.UUID
    service_id: uuid.UUID
    service: str
    revision_id: uuid.UUID
    revision: str
    endpoint_id: str
    transport: Literal["REST", "GRPC"] | None = None
    status: str
    error: str | None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    execution_kind: str | None = None
    runtime_profile: str | None = None
    environment_digest: str | None = None
    has_logs: bool = False
    log_bytes: int = 0
    logs_truncated: bool = False


class InvocationLogResponse(BaseModel):
    sequence: int
    stream: Literal["STDOUT", "STDERR"]
    content: str
    emitted_at: datetime
    created_at: datetime


class ExecutionLogResponse(BaseModel):
    sequence: int
    stream: Literal["STDOUT", "STDERR"]
    content: str
    emitted_at: datetime


class LegacyInvocationResponse(BaseModel):
    request_id: uuid.UUID
    service: str
    revision: str
    status: Literal["SUCCEEDED", "FAILED"]
    error: str | None = None
    result: Any
    logs: list[ExecutionLogResponse] = Field(default_factory=list)
    log_bytes: int = 0
    logs_truncated: bool = False


class InvocationResponse(LegacyInvocationResponse):
    error_detail: str | None = None

    @computed_field
    @property
    def task_id(self) -> uuid.UUID:
        return self.request_id


class ContractResponse(BaseModel):
    id: uuid.UUID
    service: str
    revision: str | None = None
    contract_version: str
    schema_digest: str
    source_digest: str
    proto_bundle_digest: str
    methods: list[str]
    proto_bundle_url: str
    task_proto_bundle_url: str | None = None


class AdminSessionResponse(BaseModel):
    user_id: uuid.UUID
    username: str
    email: str | None
    expires_at: datetime


class CreateApiTokenRequest(BaseModel):
    name: str

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        normalized = value.strip()
        if not 1 <= len(normalized) <= 128:
            raise ValueError("token name must contain 1-128 characters")
        return normalized


class ApiTokenResponse(BaseModel):
    id: uuid.UUID
    name: str
    token_prefix: str
    active: bool
    created_at: datetime
    revoked_at: datetime | None


class CreatedApiTokenResponse(ApiTokenResponse):
    token: str


class PublicEndpointResponse(BaseModel):
    id: str
    task_type: Literal["io", "compute"]
    io_type: list[Literal["rest", "grpc"]]
    timeout_seconds: float
    timeout_source: Literal["hook", "global"]
    parameters: dict[str, dict[str, Any]]
    response_schema: dict[str, Any]
    rest_path: str | None = None
    grpc_service: str | None = None
    grpc_method: str | None = None
    grpc_submit_method: str | None = None
    grpc_result_method: str | None = None
    rest_task_path: str | None = None
    rest_submit_path: str | None = None
    rest_status_path: str | None = None
    rest_result_path: str | None = None


class PublicServiceResponse(BaseModel):
    name: str
    revision: str
    endpoints: list[PublicEndpointResponse]
    grpc_contract_url: str | None = None
    task_proto_bundle_url: str | None = None
    grpc_status_method: str = "/pyscripts.tasks.v1.TaskService/GetTaskStatus"
