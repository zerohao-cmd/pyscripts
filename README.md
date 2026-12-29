# pyscripts

`pyscripts` is a Ray-backed platform for hosting stateless Python service
revisions. Revisions sharing an immutable runtime profile can be hot-loaded
into the same actor while retaining isolated Python module namespaces.

日常使用见 [用户使用指南](./USER_GUIDE.md)，部署步骤见
[项目部署指南](./deploy/README.md)，脚本编写规则见
[Hook 接入规范](./pyproject_interface.md)。

编写新服务时，可以从 [Hook SDK 开发教程](./docs/README.md) 开始。
网关的 `/api-docs/hook` 提供中文教程、可复制的代码和七个 [完整示例](./docs/examples/) 下载包，支持免登录阅读。

## Current vertical slice

- Register a Git-backed service.
- Register an immutable revision and its endpoint manifest.
- Atomically activate a revision in PostgreSQL and drain the old revision.
- Invoke a stable HTTP route and dispatch it to a runtime-profile actor.
- Invoke native, strongly typed unary gRPC methods through one dynamic server handler.
- Verify and hot-load ZIP artifacts by SHA-256 digest.
- Track invocation state in PostgreSQL.
- Create versioned dependency labels, validate them in temporary Ray Runtime
  Environments, and migrate services that follow an active label without
  restarting the API.
- Operate services, revisions, Proto contract downloads, and invocation history from a
  lightweight SolidJS console.

## Service configuration

Declare a service's runtime fields with [`@config`](./pyscripts_hook/README.md#service-configuration).
After the first sync, open **服务 → 配置** and provide the production values.
With SDK 0.2.3, multiple configuration classes share one service version. The
console groups fields by class and module, so names can repeat across groups.
Existing single-class versions remain valid without a data migration.
Each service uses one immutable configuration per REST or gRPC invocation.
Same-service calls inherit it. The first call to each downstream service pins
that service’s own code, runtime and configuration for the request. Use `pyscripts-db --init` before upgrading the gateway and review
the [deployment and rollback notes](./CONFIG_PLAN.md#82-上线与回退).

## Configuration

项目部署步骤见 [deploy/README.md](./deploy/README.md)：准备数据库和对象存储、
构建 Dockerfile 镜像、在 Kubernetes/K3s 启动网关和 Ray 集群、发布服务及验证调用。

The gateway, Ray startup check and database CLI load their platform settings
from [CodeConfig](https://local-codeconfig.shrx.shop) at startup. Enable the
[platform fields](deploy/CODECONFIG.md) for the target environment, including
database credentials and [Authentik settings](#management-console-sign-in).
Supply both variables through the process environment. For an interactive Bash
session, enter the application's `cfg_` token at the hidden prompt.

```bash
export CONFIG_BASE_URL=https://local-codeconfig.shrx.shop
read -rs -p 'CodeConfig application token > ' CONFIG_TOKEN
printf '\n'
export CONFIG_TOKEN
```

Both variables are mandatory. The application ignores `.env` files and local
`PYSCRIPTS_*` variables. A failed read or an empty configuration stops startup.
Each process uses one snapshot until restart. Per-service SDK `@config` values
continue to use the service release and versioning workflow.

The configured PostgreSQL database must already exist. For the current test
environment the assumed database name is `pyscripts`; override it with
`PYSCRIPTS_DATABASE_NAME` if the server uses a different name.

For local Ray development without labeled workers, enable these fields in the development CodeConfig configuration.

```text
PYSCRIPTS_RAY_ADDRESS=local
PYSCRIPTS_RAY_USE_LABEL_SELECTOR=false
```

Install and run:

```bash
uv sync --dev
uv run pyscripts-db --init
uv run uvicorn pyscripts.api:app --reload
```

### Kubernetes deployment

正式部署统一使用 Kubernetes/K3s。Dockerfile 构建网关镜像（包含 Web UI），
Kustomize 部署网关、RayCluster、认证、Service 和健康探针。
PostgreSQL 和 S3 使用已有服务；具体步骤见 [部署指南](./deploy/README.md)。
先按[配置 CodeConfig](deploy/README.md#codeconfig)的步骤创建 `pyscripts-codeconfig` Secret。
网关与 Ray 启动检查容器通过 Secret 引用获取 `CONFIG_BASE_URL` 和 `CONFIG_TOKEN`。

```bash
kubectl apply -k deploy/k8s/overlays/lan
kubectl -n pyscripts rollout status deployment/pyscripts --timeout=900s
```

内网启动只开放 Web UI/REST 的 `30080` 和 gRPC 的 `30551`，Ray 端口不对外公开。
K3s/Traefik 的 TLS 入口使用 `kubectl apply -k deploy/k8s/overlays/tls`，HTTP 与 gRPC 通过各自域名共享 `443`。
部署交付为文档和 YAML 配置示例。无 Git 的管理机可通过文件传输获得 `deploy` 目录，
保留目录结构、修改配置后，按 [部署指南](./deploy/README.md) 逐项执行命令。
网关通过 Secret 引用 Ray token；Web UI 管理会话和业务 API Token 继续分别鉴权。
网关保持单实例、单 Uvicorn worker，使用 Recreate 更新。

### Native testing

测试直接运行 Python、HTTP/gRPC 和本地 Ray 进程：

```bash
uv sync --locked --dev
uv run --no-sync pytest
```

原生进程启动测试使用临时 SQLite 和独立端口，不改现有 PostgreSQL 或运行中的服务；
Ray 集成测试实际执行 Actor 和 Compute Task。
自动化测试通过独立的模拟 CodeConfig 服务读取测试数据。原生调试和 K8s 部署的集群地址、
节点标签和容器目录参考[环境差异](deploy/CODECONFIG.md#环境差异)。

Service registration and repository URL updates accept only HTTP or HTTPS Git
addresses, such as `https://git.example.com/team/orders.git`. SSH, `git://`,
`file://`, and local filesystem paths are rejected by the management API.

### Web console

The console uses Bun, SolidJS, and local CSS only. For frontend development,
run the API on port `8000`, then start Vite's proxy-enabled development server:

```bash
cd ui
bun install
bun run dev
```

Open `http://localhost:5173`. To serve the production console from FastAPI,
build it before starting the API:

```bash
cd ui
bun run build
cd ..
uv run uvicorn pyscripts.api:app
```

FastAPI mounts `ui/dist` at `/` after all API routes. Set
`PYSCRIPTS_SERVE_UI=false` to run API-only, or change
`PYSCRIPTS_UI_DIST_PATH` when the static bundle lives elsewhere.

HTTP and gRPC run in the same process on ports `8000` and `50051` by default.
Run one application worker per pod because each process owns its gRPC listener and
immutable route snapshot. Start with one control-plane replica; multi-replica HA
requires additional coordination for publication, pool scaling, and local limits.

Run `uv run pyscripts-db` without `--init` for a read-only connectivity and
table check.

### Management console sign-in

The console uses Authentik OpenID Connect exclusively. Configure a confidential
client with an RSA signing certificate, enable authorization code and refresh
token grants, and include claims in the ID token. Map the scopes
`openid profile email offline_access`. Both the ID token and UserInfo must
carry a `groups` array containing
`PYSCRIPTS_OIDC_ADMIN_GROUP` (default `pyscripts-admin`). Set the HTTPS issuer
exactly as published, including the trailing slash, in `PYSCRIPTS_OIDC_ISSUER`.
Set `PYSCRIPTS_OIDC_CLIENT_ID` and `PYSCRIPTS_OIDC_CLIENT_SECRET` in CodeConfig.

Set `PYSCRIPTS_PUBLIC_BASE_URL` to the browser-facing Web origin. Register its
exact `/auth/oidc/callback` URL in Authentik. These five settings are the only
console login settings. Run `pyscripts-db --init` before upgrading if automatic
schema creation is off. The gateway generates a random session key once and
keeps it in `web_session_keys`. Existing users must sign in again on upgrade.

The gateway exchanges the authorization code using PKCE, verifies the signed
ID token and creates a revocable local session for up to eight hours.
Use one-hour access tokens and eight-hour refresh tokens with rotation on
every use. The gateway encrypts both tokens and renews them on demand without
extending the local session. The next management request after five minutes
or a token refresh checks the subject and groups against Authentik UserInfo.
A failed membership check revokes the session. An unavailable provider blocks
the request until a check succeeds. The Web UI polls the session and checks
again when the tab becomes visible. Signing out deletes the local session
and requests revocation of its tokens. The Authentik SSO login stays active. See the [deployment guide](deploy/README.md#authentik-登录)
for the HTTP deployment risks, Authentik configuration and upgrade steps.

### API access tokens

Business REST and gRPC invocations require a platform API Token. Administrators
create and revoke tokens from the Web console. A token grants access to every
active service and endpoint; there are no per-service permissions. Only the
token prefix and SHA-256 digest are stored, and the complete token is shown
once when it is created.

REST clients send the token as a Bearer credential:

```bash
curl -X POST 'http://localhost:8000/v1/services/example/add' \
  -H 'Authorization: Bearer pst_...' \
  -H 'Content-Type: application/json' \
  --data '{"x": 1, "y": 2}'
```

gRPC clients use the same value as call metadata:

```python
response = stub.Add(
    AddRequest(x=1, y=2),
    metadata=(("authorization", "Bearer pst_..."),),
)
```

Health checks, the public API reference, catalog, and Proto downloads remain
public. Management APIs continue to require the separate administrator session.
Always transport API Tokens over HTTPS/TLS outside a trusted development network.

The application creates its initial schema during startup. This is intended
only for the first implementation slice; versioned migrations should replace
`create_all` before production.

## Artifact contract

业务脚本从目录组织、打包、注册、发布、激活到调用的完整接入方式，以及如何在
Hook 装饰器中声明 HTTP、Compute/IO、内部调用和 gRPC 接口，见
[`pyproject_interface.md`](./pyproject_interface.md)。

An artifact is a ZIP file containing importable Python modules. `[tool.pyscript]`
selects one `module` or a list of `modules`; decorated functions become
`package.module:function` entrypoints. Relative imports are preferred, and artifact-local
absolute imports such as `from src.helpers import value` are translated into
the revision's private module namespace so concurrent revisions remain isolated.

HTTP request object keys are passed as flat keyword arguments:

```python
@hook(io_types=[IOType.Rest])
def add(x: Int64, y: Int64) -> Int64:
    return x + y
```

REST also converts `Bytes`, `Date`, `Datetime`, `DatetimeTz`, and `ArrowTable`
to the same Python objects used by generated gRPC endpoints, including nested
structures and lists. Bytes and Arrow IPC streams use Base64 strings; dates use
year/month/day objects; datetimes use millisecond timestamps, with an explicit
minute offset for `DatetimeTz`. Responses use the same JSON formats. See the
[REST JSON type contract](./pyproject_interface.md#rest-json-扩展类型) for examples.

`pyproject.toml` defines the Hook module list, a logical Runtime Label reference,
and the project's Python/dependency constraints. Hook modules define the
interface through decorators and type annotations. Service registration stores
the Git repository, an optional tracked branch, and the tracking policy. An
unset branch follows the repository's default branch; a configured branch is
cloned explicitly with single-branch history. For every new commit, the manager
checks that the referenced label satisfies `requires-python` and
`dependencies`; only then does it derive the Git-SHA revision, build the ZIP,
compute its digest, and upload the content-addressed artifact.

The Web console uses `GET /admin/services/{service_id}` for one consolidated
service view, including the active Revision and its endpoints. Git source,
tracked branch, tracking mode, and polling interval are updated with
`PATCH /admin/services/{service_id}`; the service name remains immutable because
it is part of public HTTP paths and generated Proto identity. Stopping a service
preserves its active Revision and rejects new requests; starting it again with
`POST /admin/services/{service_id}/start` restores that same Revision without a
Git pull, build, or Artifact upload. Publishing while stopped creates a READY
Revision but does not implicitly start the service.

## Business artifact object storage

Production publication stores every business ZIP in an S3-compatible object
store under a content-addressed key:

```text
s3://<bucket>/<prefix>/sha256/<first-two-hex>/<sha256>.zip
```

The database stores this stable `s3://` reference, never an expiring URL. For
each invocation the control plane generates a short-lived presigned HTTPS URL.
The Ray worker downloads it only on a node-local cache miss and verifies the
SHA-256 before loading code. Object-store credentials therefore stay in the
control-plane Pod and are not distributed to Ray workers.

Generated Proto source bundles and the internal canonical descriptor are also
stored by digest under `contracts/proto/sha256/...` and
`contracts/descriptors/sha256/...`. The contract build directory is only a
scratch workspace; a process restart does not regenerate published contracts.

Enable these object store settings in CodeConfig.

```text
PYSCRIPTS_OBJECT_STORE_ENABLED=true
PYSCRIPTS_OBJECT_STORE_ENDPOINT_URL=http://object-store.example.internal:9000
PYSCRIPTS_OBJECT_STORE_REGION=us-east-1
PYSCRIPTS_OBJECT_STORE_BUCKET=pyscripts
PYSCRIPTS_OBJECT_STORE_ARTIFACT_PREFIX=pyscripts/artifacts
PYSCRIPTS_OBJECT_STORE_ACCESS_KEY_ID=...
PYSCRIPTS_OBJECT_STORE_SECRET_ACCESS_KEY=...
PYSCRIPTS_OBJECT_STORE_ADDRESSING_STYLE=path
PYSCRIPTS_OBJECT_STORE_VERIFY_SSL=true
PYSCRIPTS_OBJECT_STORE_PRESIGN_TTL_SECONDS=3600
```

The endpoint embedded in a presigned URL must be resolvable and reachable from
Ray Worker Pods. For an in-cluster MinIO-compatible service, use its Kubernetes
service DNS name rather than `localhost` or a control-plane-only address.

## Versioned runtime profiles

The logical label (for example `data-default`) is stable, while every dependency
change creates an immutable reference such as `data-default@v2`. Dependencies
must be exactly pinned (`package==1.2.3`); URL dependencies also require a
SHA-256 fragment.

Creating a version runs a temporary Ray task with the proposed `runtime_env`,
executes `pip check`, verifies configured imports, and records the full resolved
environment plus a content digest. The first valid version is activated
automatically. Later versions remain `READY` until explicitly activated.

Business projects normally reference only the logical label, such as
`runtime = "data-default"` in `[tool.pyscript]`; `data-default@latest` is an
equivalent explicit spelling. The manager resolves its current active version
and stores that concrete `@vN` reference for scheduling and audit. Activating a
new label version first revalidates every tracking Revision. If all remain
compatible, new requests switch to the new environment while old IO Actors and
already submitted Compute Tasks drain on the previous execution snapshot.
Explicit `data-default@v2` references remain available for exceptional pinned
rollbacks and do not follow later activations.

Each runtime-label version also selects a package source. In the Web console,
choose **Default / official** or **Custom PyPI server** and enter a URL reachable
from every Ray worker, for example `http://192.168.0.11:8080/simple/`. The URL
is stored on the immutable environment version, and the control plane applies
it during temporary validation, interface discovery, and execution. For plain
HTTP URLs, the host is added to pip's trusted hosts. Index URLs entered in the
Web console cannot contain credentials.

For the `private` package source, configure the following fields in CodeConfig.

```text
PYSCRIPTS_PRIVATE_PIP_INDEX_URL=https://user:token@pypi.example.com/simple
PYSCRIPTS_PRIVATE_PIP_EXTRA_INDEX_URLS=["https://mirror.example.com/simple"]
PYSCRIPTS_PRIVATE_PIP_TRUSTED_HOSTS=[]
```

For `private`, the database stores only the choice and environment digest;
credentials are injected into Ray Runtime Env only when validating or starting
work. Custom index URLs are stored and displayed in the Web console. Prefer TLS
outside controlled development networks.

## Git webhooks

For a service whose tracking mode is `webhook`, open its Web console settings
and choose **Generate URL**. The returned URL contains a high-entropy token and
is shown only once; the database stores only its SHA-256 hash. Configure that
URL as a repository webhook with JSON payloads and Push events enabled:

- Gitea: repository **Settings → Webhooks → Add Webhook → Gitea**.
- GitLab: project **Settings → Webhooks**, paste the URL and select **Push events**.

Webhook links use the same `PYSCRIPTS_PUBLIC_BASE_URL` as OIDC sign-in. A
token can be rotated or disabled from the same settings panel. Push delivery
returns `202` immediately and synchronizes the repository in the background;
when a branch is configured, Push events for every other branch are ignored.
The currently active revision is unchanged if fetching, metadata validation,
runtime compatibility, contract generation, or artifact publication fails.

Revision, Artifact URI, and digest are generated by the manager and are not
publication inputs. Interface metadata and runtime compatibility are read from
the tracked Git commit before any Artifact is uploaded.

The KubeRay worker can use the standard `rayproject/ray:2.58.0-py312` image.
The control plane uploads the small `pyscripts` executor module with Ray and
installs only the selected Python-profile dependencies through Runtime Env.

Scheduling has two distinct layers:

- K8s/KubeRay owns immutable container-level worker types. Workers advertise
  them through the Ray label configured by
  `PYSCRIPTS_RAY_WORKER_POOL_LABEL_KEY` (default `pyscripts.worker-pool`). The
  Web/API can discover and select these values but cannot create or edit them.
- Users own versioned Python runtime labels. Each version references one
  discovered `worker_pool` and carries its own Ray `runtime_env` plus
  `environment_digest`.

IO actors are pooled by Python environment digest. Compute tasks prefer nodes
already warmed for the same digest, with a fallback that still enforces the
container worker-pool label.

Set `PYSCRIPTS_KUBERAY_CLUSTER_NAME` when the control plane runs in Kubernetes.
It will read `spec.workerGroupSpecs[].labels` from that RayCluster, so worker
types remain visible while scaled to zero. The service account needs `get` on
`rayclusters.ray.io` in `PYSCRIPTS_KUBERNETES_NAMESPACE`. Without that setting,
the catalog falls back to labels observed on currently live Ray nodes.

Declare each container worker type on its KubeRay worker group (KubeRay 1.5+):

```yaml
spec:
  workerGroupSpecs:
    - groupName: default-workers
      minReplicas: 0
      maxReplicas: 10
      labels:
        pyscripts.worker-pool: default
      template:
        spec:
          containers:
            - name: ray-worker
              image: rayproject/ray:2.58.0-py312
```

The control-plane service account only needs read access:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: pyscripts-worker-pool-reader
rules:
  - apiGroups: ["ray.io"]
    resources: ["rayclusters"]
    verbs: ["get"]
```

Management endpoints:

```text
GET  /admin/runtime-labels
GET  /admin/worker-pools
GET  /admin/actor-pools
POST /admin/runtime-labels
POST /admin/runtime-labels/{label_id}/versions
POST /admin/runtime-profile-versions/{version_id}/activate
POST /admin/runtime-profile-versions/{version_id}/retire
```

`GET /admin/actor-pools` reports each Python environment pool as Cold, Warm,
or Hot and includes desired/ready/creating Actor counts, IO lease totals,
recent request rate, capacity, and per-Actor state. Reading a Cold pool does
not start an Actor.

## Runtime monitoring

The admin console shows platform totals on the overview, per-service activity
under **服务 → 运行状态**, and shared IO Actor pools under **运行环境**. All
monitoring endpoints require an administrator session.

| Endpoint | Contents |
| --- | --- |
| `GET /admin/runtime/overview` | Per-service counts and the last Actor pool samples |
| `GET /admin/services/{service_id}/runtime` | Version combinations, endpoint counts, timeouts and oldest outstanding calls |
| `GET /admin/services/{service_id}/runtime/invocations` | On-demand call IDs and start times. Supports `endpoint_id`, `transport`, `offset` and `limit` (up to 100) |

Ingress counts include REST and gRPC calls waiting for scheduling. Each call
uses its original revision, configuration and runtime profile version. The
service page keeps the previous release visible, plus any older combinations
still in use. A root request that called another service holds one reference
to its pinned downstream version until the root finishes, even between calls.
Same-service nested calls share the root binding. A previous combination
appears drained when both its in-flight calls and its pinned references reach
zero. If the router is unavailable, missing downstream counts are unknown.
Drain indicators are observational. Retirement and deletion keep their live checks.

For the call list, `revision_id` selects an exact binding. A missing
`config_version_id` or `runtime_profile_version_id` in that selection means
the corresponding binding is null. Use `transport=SERVICE` with an exact
binding and `endpoint_id` to inspect downstream calls and their root IDs.

Visible pages share one on-demand snapshot per gateway for five seconds.
Call details are fetched separately on selection. Pool samples come from the
existing idle reaper (default 15 seconds) and can lag behind current traffic.
An idle gateway can have no pool samples. Cached code replicas may outlive
requests and can serve multiple Config versions. The monitor stores no
additional history and exposes no config values, arguments or logs.
Schema initialization adds the partial index `ix_invocations_inflight` to
existing databases. Install it before starting the gateway if automatic
schema initialization is disabled.

## Generated gRPC contract

The script declares which transports an endpoint supports. Proto files,
descriptors, and contract versions are generated by the platform:

```toml
[tool.pyscript]
spec_version = 2
runtime = "default"
module = "service"
```

The same flattened Python function handles both transports:

```python
from sc_hook import Int64, IOType, hook

@hook(io_types=[IOType.Rest, IOType.Grpc])
def add(x: Int64, y: Int64) -> Int64:
    return x + y
```

The decorator accepts `IOType.Rest`, `IOType.Grpc`, `IOType.Inner` for private
helpers and `IOType.Service` for authorized callers in the Ray cluster.
REST wraps the flattened parameters in a JSON object, while generated gRPC maps
the request message fields directly back to keyword arguments. Clients use the
downloaded Proto to generate the ordinary service Stub and protobuf messages
for their language and toolchain.

At publication time the platform:

- generates `service.proto` and its `FileDescriptorSet` from endpoint metadata;
- preserves field numbers from the previous descriptor and emits `reserved`
  names/numbers for removed or type-changed fields;
- automatically bumps the contract major version for breaking changes and the
  minor version for compatible schema additions;
- builds a deterministic Proto source ZIP and persists it in object storage.

An unchanged interface produces the same descriptor and reuses the existing
contract and Proto bundle. The initial implementation supports unary-unary RPCs. Closed
gRPC `Struct` schemas must set `additionalProperties = false`; nested `List` of
`List` is not supported.

## Published Proto contract

When a revision declares `grpc` in `io_type`, registration:

1. derives and compiles Proto sources from the interface metadata;
2. computes a canonical `schema_digest`;
3. builds a deterministic Proto source bundle;
4. stores the Proto bundle and internal canonical descriptor by digest in the
   configured object store;
5. records the contract before allowing revision activation.

Code-only revisions with the same schema digest reuse the existing contract and
Proto bundle. Contract versions are assigned automatically and never overwritten.

After activation, discover and download the contract with:

```text
GET /v1/services/{service_name}/grpc-contract
GET /v1/contracts/{contract_id}/proto.zip
```

The platform intentionally does not publish a language-specific SDK. Generate
client code from the downloaded Proto with `protoc`, `grpc_tools.protoc`, Buf,
or the standard generator for the target language.

## Endpoint timeouts

Use `@hook(io_types=[IOType.Rest, IOType.Grpc], time_out=30)` with
`pyscripts-hook>=0.2.2` to set a request timeout in seconds for one endpoint.
Omitting the argument inherits `PYSCRIPTS_INVOCATION_TIMEOUT_SECONDS` from
CodeConfig (300 seconds by default). Each public endpoint in `GET /v1/catalog`
includes the effective `timeout_seconds` and `timeout_source` (`hook` or `global`).
The REST and gRPC reference pages show these values for the selected endpoint.
See the [Hook SDK](pyscripts_hook/README.md#request-timeout)
for nested call behavior.

## IO Actor and Compute Task scheduling

Execution is split by endpoint type:

- IO endpoints are packed into asynchronous profile Actors up to
  `ACTOR_MAX_IO`. Actor leases are atomic and unconsumed reservations expire.
- IO Actor scaling is entirely system-managed; services cannot select a
  scheduling mode. A rolling request-rate window, observed execution duration,
  and current concurrency determine demand. Busy Actors are Hot, while one
  ready idle Actor is kept as a Warm transition buffer for Hot profiles.
- Scale-up is immediate: once a Hot Actor reaches
  `ACTOR_TARGET_IO_CONCURRENCY`, the Warm Actor is promoted and another Warm
  spare is prepared. Scale-down is delayed: excess Actors use
  `ACTOR_HOT_IDLE_TIMEOUT_SECONDS`; the final Warm Actor uses the longer
  `ACTOR_WARM_IDLE_TIMEOUT_SECONDS` and then the profile scales to zero.
- Compute endpoints run as stateless Ray Tasks. Ray schedules their CPU/GPU
  resources directly; `COMPUTE_MAX_PENDING_PER_PROFILE` bounds the local
  submission queue.
- Both execution paths use the same immutable runtime-profile version and Ray
  node label selector.
- A stable generic Compute Task receives only the execution snapshot and
  parameters. Service source is not captured in the remote-function closure.
- Artifact ZIPs are downloaded once per worker node into a SHA-256-addressed
  cache with a cross-process file lock. Worker processes reuse the verified
  archive and extracted files.
- Compute service modules are unloaded after every invocation so module globals
  cannot carry state into the next request. Dependencies remain in the immutable
  Runtime Env.
- Cancelling or timing out a Compute invocation cancels its Ray ObjectRef.
- Hook IO endpoints may `await target.remote_call(...)` within a service. Calls remain pinned to
  the current Revision: Compute targets become nested Ray Tasks, while IO
  targets stay asynchronous inside the current Actor. Outside Ray the same
  code runs locally for normal script development.

- For [cross-service calls](./USER_GUIDE.md#跨服务调用), use
  `await service("math-core").add.remote_call(a=1, b=2)`. The target must export
  `IOType.Service` and grant the calling service access. A job-owned Ray actor
  handles discovery, authorization, scheduling and per-request snapshots.
  The gateway publishes routing updates. Child calls use Ray directly.

Every invocation records its execution kind, artifact digest, runtime-profile
version, and environment digest. A retiring environment waits for both Actor
leases and Compute Task invocation snapshots to finish.

### Asynchronous tasks and result delivery

Save a UUID before submitting an asynchronous task. Keep the same API Token
throughout the operation. Each REST endpoint supports these calls.

| Operation | Method and path | Body or response |
| --- | --- | --- |
| Synchronous invocation | `POST /v1/services/{service_name}/{endpoint_id}` | Flat JSON arguments → execution result |
| Register | `PUT /v1/services/{service_name}/{endpoint_id}/{task_id}` | Same arguments → TaskInfo |
| Poll | `GET /v1/tasks/{task_id}` | TaskInfo with relative `status_url` and `result_url` |
| Read | `GET /v1/services/{service_name}/{endpoint_id}/{task_id}/result` | Same response schema as the synchronous invocation |

The original `PUT /v1/tasks/{task_id}` still accepts `{service, endpoint, params}`.
Both routes share the same idempotency record. The original
`GET /v1/tasks/{task_id}/result` still returns the stored response verbatim.
Use `GET /v1/openapi.json` to generate clients for active REST endpoints.
The Web guides cover `/api-docs/rest`, `/api-docs/rest/async`,
`/api-docs/grpc` and `/api-docs/grpc/async`.

The generated gRPC task stub accepts the UUID as `pyscripts-task-id`
metadata. Download the additional bundle from `task_proto_bundle_url` in
`/v1/catalog`. Both transports share the same registration, execution snapshot
and ID. Existing synchronous methods generate their own UUID and retain the
`request_id` field. Only async submissions support recovery by ID.

The gateway records ownership, a request digest and the revision, runtime and
Config versions in PostgreSQL. It sends the input directly to Ray and returns
after the Router acknowledges receipt. A disconnected caller can still query
the task. The gateway never saves or replays the input. If the outcome is
unknown, check downstream effects before taking any further action.

New asynchronous submissions require a private S3 result store. Results
expire after 24 hours by default. Status and deduplication records last seven
days. Synchronous calls return their result directly. Python output defaults
to 64 KiB per invocation. Error diagnostics have a separate 16 KiB limit.
PostgreSQL retains a short error summary and call metadata. Historic logs
remain readable until pruned.

For clients that reject additional JSON keys set `PYSCRIPTS_SYNC_REST_TASK_ID=false`.
See the [client guide](USER_GUIDE.md#异步任务和断线恢复),
[task contract](TASK_API_PLAN.md) and [rollback guide](deploy/README.md#异步任务兼容回退).

Compute endpoints may override the default task resources in their decorator:

```python
@hook(io_types=[IOType.Inner], num_cpus=2, num_gpus=0)
def forecast(data: list[Float]) -> Float:
    ...
```
