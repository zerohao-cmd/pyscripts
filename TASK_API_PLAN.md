# PyScripts 异步任务 API 改造计划

> 异步任务 API 仍是实施提案。同步 REST 和 gRPC 已在当前工作区实现 Config 绑定和执行快照列。新增异步任务时复用这部分实现。保留时间与容量参数均为建议值。

## 1. 要解决的问题

调用者在发起网络请求前生成并保存一个 UUID。即使注册成功的响应丢失，它也能凭这个 `task_id` 找到任务，或者用同一个 ID 安全地补交。REST 和 gRPC 都提供注册、查状态、取结果三项操作。只有注册能创建任务。

| 操作 | REST | gRPC，以 `demo.add` 为例 |
| --- | --- | --- |
| 注册任务 | `PUT /v1/tasks/{task_id}` | `DemoTasks.SubmitAdd(AddRequest) → TaskInfo`，ID 放在 metadata |
| 查询状态 | `GET /v1/tasks/{task_id}` | `TaskService.GetTaskStatus(TaskRef) → TaskInfo` |
| 获取结果 | `GET /v1/tasks/{task_id}/result` | `DemoTasks.GetAddResult(TaskRef) → AddResponse` |

保留现有 `POST /v1/services/{service_name}/{endpoint_id}` 和同步业务 RPC 的签名、返回值及取消语义。新任务接口独立启用。Hook、`remote_call()` 和业务函数参数不变。`IOType.Rest`、`IOType.Grpc` 仍决定公开渠道，仅声明 `Inner` 或 `Service` 的端点不能直接注册。此轮不增加取消、主动重跑、流式日志或进度百分比。

**两种协议共享 ID、归属和状态。** 双协议 Endpoint 的结果可通过两种协议读取，单协议 Endpoint 只通过声明的协议交付业务数据。补交用原协议、原方法和原内容，切换协议重交同一 ID 返回冲突，不创建第二个任务。两种协议的状态接口都能凭 ID 查询本人任务。

**在约定的去重期内，同一 ID 至多注册一个逻辑任务。** 客户端断线、轮询超时和重复读取不改变执行。数据库提交与 Ray 派发之间存在故障窗口，无法保证外部系统的副作用恰好一次。对执行情况不明的任务禁止自动重跑。

**任务在注册时固定代码、运行环境和生产配置。** 后续修改或回滚配置只影响新任务。执行快照中的 `config_version_id` 由平台填写，调用者无需传入。配置声明、激活和回滚规则见 [Config 改造计划](CONFIG_PLAN.md)。

### 1.1 客户端恢复流程

1. 为每次独立业务操作生成 UUID，推荐 UUIDv4。发请求前保存业务单号与 `task_id` 的对应关系、提交协议和原请求。重启后先读取这条记录。
2. 发起注册。若明确收到参数错误，修正后再提交。若断线、超时或响应不确定，先查原 ID，也可直接用同一请求补交。
3. 一次 `404 / NOT_FOUND` 可能发生在原事务提交之前。核对凭据后，用**原 ID** 退避重试。并发到达的两个请求由数据库裁决，禁止改用新 ID 猜测性重试。
4. `ACCEPTED`、`RUNNING` 期间按服务端建议间隔加随机抖动查询。等待超时可随时退出，以后继续查。终态按可用格式读取结果，读取失败只重试读取。
5. 遇到 ID 冲突、结果过期或 `OUTCOME_UNKNOWN` 停止自动提交。只有业务明确要求再次执行，并确认外部影响后，才使用新 ID。

## 2. 对外契约

### 2.1 REST

三项操作都传 `Authorization: Bearer <token>`。注册时平台 ID 只出现在路径，业务字段保持在 `params` 内。以下请求提交一次加法任务。

```http
PUT /v1/tasks/01942ed5-3b82-7000-8000-123456789abc HTTP/1.1
Authorization: Bearer <token>
Content-Type: application/json

{"service":"demo","endpoint":"add","params":{"a":1,"b":2}}
```

首次提交事务成功后返回 `201 Created`，`Location` 指向状态 URL。重复提交返回 `200 OK` 和当前状态，可能已经完成。查询状态也返回 `200 OK`。状态查询只读元数据，不拉取参数、日志和大结果。以下示例为首次注册响应。

```json
{
  "task_id": "01942ed5-3b82-7000-8000-123456789abc",
  "service": "demo",
  "endpoint": "add",
  "revision": "r102",
  "transport": "REST",
  "status": "ACCEPTED",
  "created_at": "2026-01-01T10:00:00Z",
  "started_at": null,
  "finished_at": null,
  "error_code": null,
  "error": null,
  "available_formats": [],
  "format_errors": {},
  "result_expires_at": null,
  "dedup_expires_at": null,
  "contract_id": "22222222-2222-4222-8222-222222222222",
  "grpc_result_method": "/pyscripts.generated.demo_s11111111111111111111111111111111.v1.tasks.DemoTasks/GetAddResult",
  "retry_after_ms": 1000
}
```

时间使用 UTC。终态后给出去重截止时间。有结果时还会给出结果保留截止时间和可读格式，例如 `["REST", "GRPC"]`。无 gRPC 契约时，相应字段为空。查询结果可重复调用，读取不消费结果。REST 结果保留现有业务字段及日志结构。

```json
{
  "task_id": "01942ed5-3b82-7000-8000-123456789abc",
  "service": "demo",
  "endpoint": "add",
  "revision": "r102",
  "status": "SUCCEEDED",
  "result": 3,
  "error": null,
  "logs": [],
  "log_bytes": 0,
  "logs_truncated": false
}
```

### 2.2 gRPC

沿用生成 Stub 和 unary-unary。**业务类型由具体 RPC 决定**。注册复用 `AddRequest`，取结果复用 `AddResponse`，查询状态使用平台公共类型。注册 metadata 中必须且只能有一个 `pyscripts-task-id`。这样业务参数中即使有 `task_id` 也不会冲突，网关仍能原样转发 protobuf 字节。

公共文件 `pyscripts_tasks/v1/tasks.proto`

```proto
syntax = "proto3";
package pyscripts.tasks.v1;

service TaskService {
  rpc GetTaskStatus(TaskRef) returns (TaskInfo);
}
message TaskRef { string task_id = 1; }
enum TaskState {
  TASK_STATE_UNSPECIFIED = 0;
  ACCEPTED = 1;
  RUNNING = 2;
  SUCCEEDED = 3;
  FAILED = 4;
  TIMED_OUT = 5;
  CANCELLED = 6;
}
message TaskInfo {
  string task_id = 1;
  string service = 2;
  string endpoint = 3;
  string revision = 4;
  string transport = 5;
  TaskState status = 6;
  string created_at = 7;
  optional string started_at = 8;
  optional string finished_at = 9;
  optional string error_code = 10;
  optional string error = 11;
  repeated string available_formats = 12;
  optional string result_expires_at = 13;
  optional string dedup_expires_at = 14;
  optional string contract_id = 15;
  optional string grpc_result_method = 16;
  uint32 retry_after_ms = 17;
  map<string, string> format_errors = 18;
}
```

每个业务契约另生成 `task_api.proto`。以下用固定示例服务 UUID 演示路径，实际从已发布描述符取包名、方法名和输入输出类型。一个服务的所有公开 gRPC Endpoint 共用一个任务服务。

```proto
syntax = "proto3";
package pyscripts.generated.demo_s11111111111111111111111111111111.v1.tasks;
import "pyscripts_tasks/v1/tasks.proto";
import "pyscripts_demo_s11111111111111111111111111111111_sdk_proto/v1/service.proto";

service DemoTasks {
  rpc SubmitAdd(.pyscripts.generated.demo_s11111111111111111111111111111111.v1.AddRequest)
      returns (.pyscripts.tasks.v1.TaskInfo);
  rpc GetAddResult(.pyscripts.tasks.v1.TaskRef)
      returns (.pyscripts.generated.demo_s11111111111111111111111111111111.v1.AddResponse);
}
```

客户端示例中 `jobs` 和 `control` 分别为 `DemoTasksStub`、`TaskServiceStub`。其中 `task_id` 已在本地保存。

```python
auth = (("authorization", f"Bearer {token}"),)
ref = tasks_pb2.TaskRef(task_id=task_id)
jobs.SubmitAdd(
    service_pb2.AddRequest(a=1, b=2),
    metadata=auth + (("pyscripts-task-id", task_id),),
    timeout=5,
)
info = control.GetTaskStatus(ref, metadata=auth, timeout=5)
if "GRPC" in info.available_formats:
    response = jobs.GetAddResult(ref, metadata=auth, timeout=10)
    print(response.execution.status, response.execution.request_id)
```

状态采用独立的 `TaskState`。已有的 `PyscriptsExecutionStatus` 继续表示业务成功或失败，`response.execution.request_id` 与 `task_id` 相同。客户端按 `execution.status` 判断结果，不能把失败时的 protobuf 标量默认值当成业务返回值。

### 2.3 两种协议统一处理的边界

| 情况 | HTTP | gRPC | 行为 |
| --- | --- | --- | --- |
| 首次注册 / 同请求补交 | 201 / 200 | OK | 返回同一 ID 的 TaskInfo |
| 无效或已撤销凭据 | 401 | UNAUTHENTICATED | 不创建或泄露任务 |
| 缺少、重复或非法 ID，注册参数格式不合法 | 422 | INVALID_ARGUMENT | 拒绝注册 |
| 未找到、无权访问，或新任务请求了不可用 Endpoint | 404 | NOT_FOUND | 不透露其他调用者的信息 |
| 同一所有者、同 ID、不同内容 | 409 | ALREADY_EXISTS | `TASK_ID_CONFLICT`，不覆盖 |
| 新任务的活动 Revision 需要配置但没有可用版本 | 409 | FAILED_PRECONDITION | `CONFIG_NOT_READY`，不占用 ID。待配置的新 Revision 不影响旧活动版本 |
| 新任务超过队列配额 | 429 | RESOURCE_EXHAUSTED | 退避，补交已有任务不占新配额 |
| 结果尚未就绪 | 202 + Retry-After | FAILED_PRECONDITION | `RESULT_NOT_READY`，转查状态 |
| 成功或有业务失败响应 | 200 | OK | 返回对应类型，业务失败有错误和日志 |
| 终态无业务响应、结果方法或格式不匹配 | 409 | FAILED_PRECONDITION | `NO_RESULT` 或 `RESULT_FORMAT_MISMATCH` |
| 注册请求过大 | 413 | RESOURCE_EXHAUSTED | `REQUEST_TOO_LARGE` |
| 指定的结果超出交付上限 | 409 | RESOURCE_EXHAUSTED | `RESULT_TOO_LARGE`，查看其他可读格式 |
| 执行情况不明且没有结果 | 409 | FAILED_PRECONDITION | `OUTCOME_UNKNOWN`，核查业务副作用 |
| 结果已清理，去重记录仍在 | 410 | FAILED_PRECONDITION | `RESULT_EXPIRED`，状态仍可查 |
| 存储暂不可用 | 503 | UNAVAILABLE | 原 ID 重试，不触发重算 |

错误使用稳定的 `error_code`，REST 放在响应体，gRPC 放在尾部 metadata 的 `pyscripts-error-code`。原生 gRPC 未知路径保留 `UNIMPLEMENTED`。注册时 REST 按现有 Hook Schema 校验 JSON，gRPC 只校验路由、metadata 和尺寸。protobuf 业务解码仍由 Worker 完成，已接收的非法业务载荷在调用 Hook 前以 `FAILED / INVALID_PAYLOAD` 结束。

**状态查询与结果查询分别判断。** 在去重期内，下列三种情况查状态都返回 `200 / OK`。表中错误码针对取结果操作。客户端不能仅凭 `available_formats` 为空就发起新任务。

| 状态响应 | 取结果操作的错误码 | 调用方处理 |
| --- | --- | --- |
| `ACCEPTED` 或 `RUNNING`，无结果 | `RESULT_NOT_READY` | 继续轮询 |
| 原终态不变，`result_expires_at` 已到，可读格式清空 | `RESULT_EXPIRED` | 停止轮询，补交同一 ID 也不会恢复结果 |
| `FAILED` 且 `error_code=OUTCOME_UNKNOWN` | `OUTCOME_UNKNOWN` | 停止自动重试，按业务单号核对外部系统 |

## 3. 共享的任务服务与数据库

在 [api.py](src/pyscripts/api.py) 和 [gRPC 网关](src/pyscripts/grpc_gateway/server.py) 之下新增同一个 `TaskService`。协议适配器只负责提取身份、路由、载荷及转换错误。两边均调用 `submit`、`get_status`、`get_result`，避免出现两套去重和权限判断。任务请求的超时只限制本次 API 交互。

```mermaid
flowchart LR
    REST[REST] --> T[TaskService]
    GRPC[gRPC] --> T
    T -->|注册或查询| DB[(PostgreSQL)]
    T -->|写入参数或读取结果| S[(大对象存储)]
    DB -->|领取已提交任务| D[TaskDispatcher]
    D --> P[ProfilePoolScheduler]
    P --> IO[IO Actor]
    P --> C[Compute Task]
    IO -->|执行结果| D
    C -->|执行结果| D
    D -->|写大结果| S
    D -->|提交结果引用、日志和终态| DB
```

### 3.1 身份与幂等

- 沿用 Bearer Token。将 [validate_api_token](src/pyscripts/repository.py) 的底层查询扩展为返回有效的 `ApiAccessToken.id`，保留原布尔接口供同步调用。首版以这个 ID 作为任务所有者，三项操作都校验。仅保存 ID，不保存 Token 明文。共享 Token 即共享任务可见性，撤销后失去访问权，新 Token 默认不继承。若需要无缝轮换，先引入跨 Token 稳定的调用方身份。
- `task_id` 为全局唯一 UUID，规范化后与现有 `invocations.id`、Ray 上下文的 `request_id` 一致。旧同步记录没有任务归属，禁止用任务 API 读取或覆盖。其他所有者重复提交同一 ID 统一返回不可见。
- 请求摘要使用带版本号的无歧义编码，覆盖协议、提交目标和参数。REST 目标为服务名和 Endpoint ID，参数为严格 JSON，递归排序对象键，保留数组顺序，拒绝重复键和非有限数值，固定数值序列化规则。gRPC 目标为完整提交 RPC 路径，参数为原始 protobuf 字节。重试应复用原序列化内容，字节不同按冲突处理，避免网关解析业务消息。摘要排除 Token、时间、追踪头及平台选择的代码、环境和配置版本。生产配置值也不参与摘要。
- **先按身份和 ID 查旧任务，再解析活动版本。** 相同摘要直接返回原状态，包括已失败、已超时和已停止服务的任务。不同摘要返回冲突。补交不能改写 `config_version_id`、触发重排队、更新参数、重置计时或延长保留期。

### 3.2 最小持久化变更

复用 [models.py](src/pyscripts/models.py) 的调用、执行快照及日志表。登记表负责 ID 唯一性和调度，调用表仍是执行状态的唯一来源。采用增量建表和可空列迁移。

| 表 | 主要字段和规则 |
| --- | --- |
| `invocations` | 异步任务显式赋值 `id=task_id`，初始 `ACCEPTED`，`started_at=NULL`。同步调用保持自动生成 UUID |
| `invocation_executions` | 首次注册即写入 `runtime_profile_version_id`、`config_version_id`、环境摘要、Artifact 摘要及执行类型。`config_version_id` 是带索引的可空 UUID 外键，指向 `service_config_versions.id`，删除受限 |
| `invocation_logs` | 沿用日志分块、时间戳和截断标记，保留期内与任务关联 |
| 新增 `task_requests` | `task_id` 主键，`owner_token_id`、`request_digest`、`digest_version`、原目标、`contract_id`、结果 RPC 路径、`error_code`、`format_errors`、`needs_reconciliation`、排队截止时间、`next_run_at`、`lease_owner`、`lease_epoch`、`lease_until`、结果和去重截止时间。可空唯一外键 `invocation_id` 引用同 ID 的调用，删除时置空供保留去重标记 |
| 新增 `task_payloads` | 主键 `(task_id, kind, format)`。区分请求与返回、REST 与 GRPC。保存内联字节或稳定对象 URI，二者互斥，另存大小和摘要 |
| 新增 `task_contracts` | 按业务契约 ID 与任务 API 版本唯一保存任务 Proto 包、描述符的 URI 和摘要、方法映射及 READY 状态。历史 RPC 路径保留到对应任务去重期结束 |

增加按入队时间领取、过期租约恢复、结果清理和去重到期清理的索引。状态轮询通过主键查小表。通过 [db.py](src/pyscripts/db.py) 和 `pyscripts-db --init` 提供可重复执行的升级步骤，已有表的新索引单独迁移并核验。生产先串行执行迁移，避免多个进程争抢 DDL。旧同步记录无需补造参数、结果或身份。

### 3.3 注册事务

1. 校验凭据、ID、请求尺寸和基础结构，计算摘要。命中已有任务时直接走去重路径，已有任务不受新任务开关和配额影响。
2. 未命中时，准备载荷。若走 S3，将大参数写入本次尝试专用的不可变对象，校验后再引用。并发败者和事务失败留下的未引用对象由清理器回收。数据库事务期间不等待远端上传或 Ray。
3. 在短事务内执行 `INSERT INTO task_requests (...) VALUES (...) ON CONFLICT (task_id) DO NOTHING RETURNING task_id`。没有插入的请求重新读取胜者并校验所有者、摘要。**唯一约束裁决并发**，不得依赖进程锁或单独的预查询。
4. 仅胜者检查服务启停、协议、配额和活动契约。与发布、环境切换和配置更新协调加锁，读取同一时点的代码、运行环境与配置绑定。验证 REST Schema 和配置兼容性，在同一事务写入 `ACCEPTED` 调用、执行快照、参数引用并关联登记行。若预校验耗时长则提前做，事务内比对版本，变化时重验。任一步失败回滚全部记录，包括与历史同步 ID 的主键碰撞。
5. 提交成功才返回。Dispatcher 轮询已提交记录，数据库同时充当持久队列。即使在提交后、响应前进程崩溃，也有完整的任务可恢复。通知只用于降低等待时间，不能成为唯一唤醒机制。

### 3.4 执行快照的配置绑定

首次登记时从同一事务读取活动绑定。代码激活、Config 保存、Runtime Label 变更和整次发布恢复都会产生关联的 `service_releases` 记录。可按发布记录核对三项版本，任务恢复以本次执行记录中已经持久化的 ID 为准。恢复历史发布可能重新启用 DRAINING 代码或旧配置，绝不改变已登记任务的代码、运行环境或配置。待补齐字段、待确认移除全部配置的 READY 代码不会抢占活动绑定。

同步 gRPC 可保留已匹配旧路由的引用。异步注册必须在事务内重新核实服务、方法与活动绑定，不能直接接受过期路由快照。旧 ID 的重放先查登记记录，不受本次路由或配置是否就绪影响。

| 快照项 | 持久化位置 | 首次注册时的数据来源 |
| --- | --- | --- |
| 代码 | `invocations.revision_id` | 已核验的活动 Revision |
| 运行环境 | `invocation_executions.runtime_profile_version_id` | 该 Revision 当时绑定的环境版本 |
| 生产配置 | `invocation_executions.config_version_id` | 同一服务的 `active_config_version_id`，按该 Revision 的 `config_schema` 校验 |

- REST 和 gRPC 走相同的登记逻辑。没有声明 Config 的 Revision 和既有无配置历史记录使用 `NULL`，不得事后回填当前值。声明了 Config 时必须绑定一份属于该服务且字段、类型完整匹配的不可变配置。禁止通过 params 或 metadata 指定平台版本。
- 快照只存引用。配置值不进入请求、任务表、对象存储载荷、公共 `TaskInfo` 或业务 Proto。管理员调用详情显示版本号和 ID。状态查询、已完成结果读取及幂等重放都不依赖重新加载配置。
- 例如任务 A 在 V3 下注册，排队期间切到 V4。A 的补交、重新领取和所有子调用仍使用 V3，新 ID 的任务 B 使用 V4。之后再修改或回滚配置也不改变 A 和 B。

## 4. 后台调度、断线和故障恢复

### 4.1 领取和派发

在 FastAPI lifespan 启动独立于请求的 `TaskDispatcher`，复用现有 [ProfilePoolScheduler](src/pyscripts/runtime/directory.py)。首版维持 [Kubernetes 单副本、单 worker、Recreate](deploy/k8s/base/control-plane.yaml)。领取逻辑可并发测试，整个平台扩副本仍需协调现有 Actor 生命周期和其他后台工作。

| 当前状态 | 允许的后续状态 | 对调用者的含义 |
| --- | --- | --- |
| `ACCEPTED` | `RUNNING`、`TIMED_OUT`、`FAILED` | 任务已持久化，尚未派发。等待资源或恢复领取期间保持此状态 |
| `RUNNING` | `SUCCEEDED`、`FAILED`、`TIMED_OUT` | 已进入派发与执行阶段，不保证 Worker 已开始运行脚本 |
| 终态 | 无 | 状态不可倒退。结果过期只改变可读性。保留已有 `CANCELLED` 枚举，本期没有用户取消入口 |

1. 按全局和运行环境并发余量限量领取。PostgreSQL 用 `FOR UPDATE OF ... SKIP LOCKED` 选取到期、未被有效租约占用的 `ACCEPTED` 任务，事务中写入执行者、递增的租约代次和截止时间。立即提交，执行期间不持有行锁。
2. 按快照中的 `revision_id`、`runtime_profile_version_id`、环境和 Artifact 摘要重建 `ResolvedEndpoint`。按 `config_version_id` 读取原服务的不可变配置，用原 Revision 校验并生成只读执行上下文。保留完整 Manifest 供内部调用，重新签发短期下载地址。重启和重新领取走同一路径，禁止改查当前活动绑定或使用测试默认值。
3. 下载并核验参数，REST 用固定 Schema 恢复 Python 值，gRPC 保留原始字节。复用 IO 预留和 Compute 并发限制。在实际调用业务 `.remote()` 之前，按任务 ID、租约代次、有效期和原状态条件更新为 `RUNNING`，设置 `started_at`，提交成功后才能派发。更新失败释放预留，禁止执行。调度器需提供这个明确的派发边界。
4. 在执行和结果落盘阶段定时续租。完成写入必须校验同一代次和状态，旧执行者不得覆盖已确认的终态。将输出、错误、日志、计时和终态一起提交，成功状态必须能对应到已持久化的结果。
5. 排队时间、脚本执行时间、客户端等待时间分别计时。容量不足且确定未派发时，释放租约，带退避回到队列。排队过久记 `TIMED_OUT / QUEUE_TIMEOUT`。执行超时使用任务绑定 Revision 的 `@hook(time_out=...)`，未设置时继承 CodeConfig 的 `PYSCRIPTS_INVOCATION_TIMEOUT_SECONDS`。沿用现有按 IO lease 或 Compute ObjectRef 取消的机制，标为 `TIMED_OUT / EXECUTION_TIMEOUT`。客户端断线不触发这些取消动作。

复用 `service_config.snapshot()` 校验并读取配置。缓存按服务、不可变版本 ID 和字段定义摘要隔离，进程内最多 256 条 LRU。即使热更新后旧条目已淘汰，恢复时也按原 ID 加载。配置最多 100 个字段，规范化 JSON 不超过 64 KiB。业务参数配额独立计算，调度内存需要计入并发快照的开销。派发前核验 SDK 能力、配置协议与 V11 Actor 兼容性，旧执行器不得领取需要 Config 的任务。

Dispatcher 将固定的版本 ID 和对应字段值通过内部参数传给 IO Actor 或 Compute Task。Worker 以 `ContextVar` 绑定本次配置。同服务的 `remote_call()` 沿用父任务的同一份配置，跨进程时显式传递。退出、异常及取消时恢复上下文，不在 Actor 实例或模块全局缓存当前值。

跨服务 `remote_call()` 由 Ray 调度器在首次访问每个下游时固定其独立的 Revision、Runtime Profile 和 `config_version_id`。后续访问复用快照并再次校验授权。当前同步路径把子调用明细保存在根执行的 `invocation_executions.service_calls`，用于审计。异步任务登记只固定入口服务，不能据此假定登记时已知完整调用图，也不能依赖完成后才写入的明细安全重放有副作用的子调用。

### 4.2 恢复规则

| 故障窗口 | 恢复动作 |
| --- | --- |
| 注册事务未提交 | 没有可执行任务，原 ID 可以补交 |
| 已提交，注册响应丢失 | 查状态或同 ID 补交，返回同一任务 |
| 领取后崩溃，仍为 `ACCEPTED` | 租约到期后可重新领取。旧代次无法转为 `RUNNING` |
| 派发前配置读取失败 | 存储暂不可用时只重试读取原 ID，受排队截止时间限制。确认引用缺失、跨服务或与原 Schema 不符时记 `FAILED / CONFIG_SNAPSHOT_INVALID` 并告警，不调用 Hook |
| 已提交 `RUNNING`，无法证明业务是否执行 | 尝试核实执行或结果。不能确认时记录 `FAILED / OUTCOME_UNKNOWN`，告警并禁止自动重跑，即使可能尚未发出 Ray 调用 |
| 业务已完成，结果写入暂时失败 | 持有结果时仅重试存储和终态提交。提交响应丢失先查数据库，禁止为补结果重跑脚本 |
| 终态已提交，取结果时断线 | 按原 ID 重复读取，结果不变 |
| API 重启或 Pod 收到终止信号 | 停止领取，等待已派发任务落盘，再关闭 scheduler。超出宽限期按上述状态恢复，禁止把所有 `RUNNING` 重置为等待执行 |

执行情况不明时，“停止自动重跑”和“确定旧执行已释放”应分别处理。用独立待核查标记继续保护可能存活的执行，直到确认 Ray 工作已结束或人工核清，禁止仅凭租约过期就释放旧环境。运维记录保留任务 ID、租约代次和可用的 Ray 标识。写入外部系统的 Hook 可使用同一业务单号做下游去重。

### 4.3 发布、停服与回收

- 服务停止后拒绝新任务，已接收任务按原快照继续执行，原 ID 重放及查询继续可用。旧版本任务不能转到新版本。注册与停服、版本切换要有明确的事务先后顺序。
- 配置热更新和回滚仅切换新请求的绑定。保护活动配置、在途执行、待核查任务和所有尚存执行记录引用的历史版本。结果或日志到期不删除配置版本。删除服务时先检查在途及待核查任务，再清理执行引用、解除活动绑定并按发布记录、配置历史、Revision 的顺序清理，去重标记不保留配置值。
- 当前 [环境切换](src/pyscripts/repository.py) 会更新跟随标签的绑定。[环境回收](src/pyscripts/api.py) 当前先调用 `retire_profile` 再检查在途调用。改为排空前先检查已接收、执行中及待核查的任务，最终回收前再核验一次，避免旧任务还在队列时关掉其执行环境。
- 删除服务前继续阻止删除在途和待核查任务。管理员明确删除服务时同步清理可读业务数据和日志，去重期内仅保留不可复用的 ID、归属、摘要、截止时间及识别旧路径所需的最小信息。原所有者查已删除任务返回 `410 / FAILED_PRECONDITION` 和 `TASK_DELETED`。同名服务重建也不得接管原 ID。

## 5. 结果、日志与过期策略

### 5.1 只执行一次业务函数，按协议编码

1. 在 [runtime/loader.py](src/pyscripts/runtime/loader.py) 的两条入口抽出任务专用的返回处理。Hook 执行结束时，先保留 Python 返回值和 `ExecutionOutcome`，再按注册时公开的渠道编码。同步调用继续走原逻辑。IO Actor 和 Compute 使用同一处理函数。
2. REST 使用 [encode_value](src/pyscripts/contracts/validation.py) 和原响应 Schema 保存 JSON。gRPC 使用 [generated_response_value 和 GrpcCodec](src/pyscripts/runtime/protobuf.py) 及固定 Revision 的 DescriptorPool，在 Worker 生成含 `execution` 的业务响应字节。网关只读写最终字节。双协议 Endpoint 在同一次执行中生成两份表示，避免查询时加载脚本或依赖活动版本。
3. 正常脚本异常沿用 `FAILED` 响应、错误及截断日志。没有业务响应的调度异常、超时和执行不明，通过状态接口返回原因。若只有一种表示编码成功，保留业务状态和成功的表示，在 `format_errors` 标出不可用格式及原因。若全部表示失败，记 `FAILED / RESULT_ENCODING_FAILED`，明确业务可能已执行。任何编码错误都不触发脚本重跑。
4. 小载荷内联 PostgreSQL，大载荷走独立任务对象前缀。扩展 [storage.py](src/pyscripts/storage.py) 支持按授权读取、校验和清理，任务对象不得随公开 Proto 下载。对象地址包含任务、写入代次和内容摘要。先落对象，再在终态事务中保存引用。过期清理、孤儿扫描都需防止删除其他提交正在写入或已引用的对象。
5. 存储与传输分别限流。当前 gRPC 默认收发各 4 MiB，S3 不能消除 unary 消息上限。注册过大返回 `413 / RESOURCE_EXHAUSTED`。结果编码后按完整响应尺寸检查，超限格式标记 `RESULT_TOO_LARGE`，状态列出其他可读格式。部署时对齐网关、代理与客户端限制。对象存储关闭时，小载荷仍可用，超出内联上限明确报错。
6. 任务存储只保存必要的线格式载荷，禁止持久化 Python pickle、预签名 URL、调用凭据或私有依赖源密码。参数和结果均视作敏感数据，访问日志和指标不包含内容。管理员调用列表默认不展示业务参数和结果。

### 5.2 推荐初始值

| 项目 | 建议 | 说明 |
| --- | --- | --- |
| 队列等待上限 | 30 分钟 | 区分排队超时和运行超时，可按部署调整 |
| 脚本执行上限 | 沿用现有默认 300 秒 | 异步注册不会延长脚本允许的运行时间，长任务另行配置 |
| 领取租约 / 心跳 | 60 秒 / 15 秒 | 独立于 IO Actor 的预留 lease，使用数据库时间判断 |
| 轮询状态 | 首次 1 秒，逐步增至 10 秒 | 终态停止轮询 |
| 参数 | 终态确认后清理 | 保留请求摘要供补交比对，执行未决时先保护恢复所需信息 |
| 结果和日志 | 终态起 24 小时 | 到期只清理内容，状态显示过期 |
| 状态和 ID 去重记录 | 终态起 7 天 | 覆盖业务最大重试窗口，且不得早于结果过期 |

**保留期属于调用契约**。未完成的任务不因时间或数量被清理。修改 [调用记录清理逻辑](src/pyscripts/repository.py)，让异步任务脱离现有 Endpoint 最近 N 条策略，包括管理员下调保留数时的主动清理。回收先让查询识别过期，再异步删除对象和行，删除失败可重复执行。超过去重期后平台可能无法识别旧 ID，客户端不得自动补交过期任务或主动复用 ID。若业务需要永久防重，保留最小 ID 记录并单独评估容量。

## 6. gRPC 契约发布与历史路由

现有 [生成器](src/pyscripts/contracts/generator.py) 按历史 descriptor 计算业务契约版本，[构建器](src/pyscripts/contracts/builder.py) 校验 Artifact 内的 Proto 与描述符一致，[路由表](src/pyscripts/grpc_gateway/registry.py) 只装载活动 Endpoint。直接改写旧包会影响摘要和版本判断，直接依赖活动路由则无法读取停服前的任务。

1. **独立生成任务契约包**。从已发布的 `service.proto` 和 descriptor 派生第 2 节的两个文件。用 `protoc` 验证所有依赖和 Stub，将三部分源码打成自包含的 `task-proto.zip`。按业务 schema digest 和任务 API 版本复用，记录完整签名、方法映射及摘要。保持原 `proto.zip`、Artifact 和历史字段号不变，任务服务不参与原生成器的破坏性变更判定。
2. **升级现有服务**。为存量契约提供可重入的批量构建步骤，不要求业务代码变更。新发布在激活任务路由前检查任务契约 READY，构建失败不影响已运行的同步 RPC。重启读取已发布产物，无需重新生成。
3. **发现与下载**。扩展 `/v1/catalog` 和契约元数据，公布实际启用的任务路径、提交与取结果 RPC、公共状态 RPC、`task_proto_bundle_url`。使用 `/v1/contracts/{contract_id}/task-proto.zip` 下载对应版本。状态中的 `contract_id`、`grpc_result_method` 可定位旧契约。公共状态 Proto 也需独立可获取。
4. **路由分工**。在现有单个 `GenericRpcHandler` 内区分同步调用、注册、状态、结果。全局状态路径常驻。注册路径仅允许活动目标接收新 ID，旧路径只允许重放已有任务。结果路径按任务绑定的服务、Endpoint、契约主版本和方法校验后返回已存字节，不调用调度器。错误方法即使输入参数相同也不可读取结果。
5. **更新和重启**。原子刷新活动路由和保留期内的历史任务路径，合并相同兼容路径，按任务记录决定读取版本。刷新滞后时，提交前仍在数据库事务里核对目标。扩展服务激活的路径冲突检查，保留平台命名空间。升级到新主版本、停服、重启和结果过期都要覆盖测试。

## 7. 分阶段实施清单

各阶段以可合并的变更为单位。阶段 1、2 是两种协议的共同基础。阶段 3 和 4 可在共享接口确定后并行开发，首轮正式开放需两种协议一起通过验收。

| 阶段 | 实施内容和主要位置 | 完成条件 |
| --- | --- | --- |
| 0 · 冻结契约 | `schemas.py`、公共 Proto、测试样例、错误码和 ID 规则 | 用同一个 demo 验证 REST 样例、生成 Stub 和旧同步调用 |
| 1 · 原子登记 | `models.py`、`db.py`、`repository.py`，新增 `tasks/service.py`、`tasks/repository.py`，复用 Config 已有的版本表和 `config_version_id` 迁移 | 空库和老库升级可重复，同 ID 竞争只有一条调用和一份输入，三项版本绑定一致，权限隔离通过 |
| 2 · 后台执行与结果 | 新增 `tasks/dispatcher.py`、`tasks/payloads.py`，改 `api.py` 生命周期、`runtime/directory.py`、`loader.py`、`actor.py`、`compute.py`、`output.py`、`storage.py` | 断线后继续执行，重启按原配置恢复排队，租约过期不重复派发，IO 和 Compute 都能持久化两种表示 |
| 3 · REST | 新增 `tasks/rest.py` 并在 `api.py` 注册，补 `schemas.py` 和 OpenAPI | 注册、查状态、取结果及重复提交均通过，覆盖真实断线 |
| 4 · gRPC | 新增 `contracts/task_api.py`、`grpc_gateway/tasks.py`，更新 `builder.py`、`registry.py`、`server.py` 及契约下载 | 存量与新契约均能编译，强类型 Stub 跑通三项操作，旧任务跨版本可读 |
| 5 · 生命周期与运维 | `config.py`、CodeConfig 配置定义、保留策略、服务删除、环境回收、`deploy/`、健康检查及监控 | 孤儿对象可清理，停服和升级不丢任务，异常执行可定位，完成回滚演练 |
| 6 · 使用端和发布 | `ui/src/ApiDocs.tsx`、`apiDocExamples.ts`、`types.ts`、`App.tsx`、`USER_GUIDE.md`、`README.md` | 页面展示真实 RPC 和任务 ID，提供两种协议的提交、轮询、断线恢复示例，完成灰度验收 |

### 7.1 测试与验收

扩展 `tests/test_api.py`、`test_grpc_gateway.py`、`test_contract_generator.py`、`test_scheduler.py`、`test_retirement_recovery.py`、`test_storage.py` 和 `ui/tests/apiDocs.test.ts`。新增面向 PostgreSQL 的并发与崩溃恢复测试。SQLite 用于快速测试，行锁和并发结论必须在真实 PostgreSQL 验证。

| 测试场景 | 必须观察到的结果 |
| --- | --- |
| REST / gRPC × IO / Compute × 成功 / 业务失败 | 三项操作全部可用，状态、日志及返回类型一致，脚本只调用一次 |
| 100 个同 ID 同内容并发注册，两个 Dispatcher 竞争 | 一条调用、一个有效领取者、正常执行下仅一次 Hook 调用。用独立计数器核验，不能只数数据库行 |
| 同 ID 不同参数、服务、Endpoint、协议或身份 | 原任务完全不变。所有者收到冲突，其他调用者无法获取内容 |
| 在提交前、提交后响应前、取结果中途分别断开 | 用原 ID 查询或补交可恢复。gRPC deadline 到期和 HTTP 连接断开均不取消后台任务 |
| 领取前、领取后、派发后、结果写入时杀进程 | 已知未派发可恢复，可能已派发不重跑，过期代次无法写入，持久化失败不假报成功 |
| 排队时切换代码和运行环境，随后停服及重启 | 旧任务仍使用原快照，原 gRPC Stub 可回读，新 ID 遵循新配置或被拒绝 |
| 注册与配置更新并发，排队时回滚，再跨进程调用 | REST、gRPC 各自只观察到完整版本组合。原 ID 重放与恢复不换配置，同服务子任务继承原版本，新任务使用新版本 |
| 无 Config、快照损坏、旧版本仍有引用 | 无配置任务正常运行，损坏时不执行脚本、不读默认值，引用中的版本不能被清理 |
| 双协议交叉读取，日期、Bytes、ArrowTable、嵌套结构、空值边界和超限 | 业务值一致，单协议接口无越权读取，错误格式和错误方法明确拒绝，状态轮询不读取大对象 |
| 结果到期、日志保留数降至 1、服务删除重建、撤销 Token | 去重窗口内不重建任务，已撤销 Token 无法读写，过期不触发重算 |
| 关闭新任务入口，回归旧 REST 和同步 gRPC | 原有 Proto、路由、状态、取消和日志行为保持兼容 |

建议把 `uv run pytest`、独立 PostgreSQL 多连接测试、真实 Ray 与对象存储集成测试，以及 UI 目录下的 `bun test` 和 `bun run build` 纳入发布检查。故障演练使用隔离环境，记录实际派发次数、脚本副作用计数、队列等待及结果可读取时间。

### 7.2 灰度和回滚

1. 先部署增量数据库结构和兼容读写代码。分别控制新 ID 注册、后台领取、状态与结果读取。初始化存量任务契约，验证新旧 Stub。若修改了 Actor 返回协议，更新 Actor 名称中的协议版本，旧 Actor 排空后回收。
2. 在测试环境配齐 PostgreSQL、Ray 和对象存储，跑完故障矩阵。生产先对一个示例服务同时开放 REST 和 gRPC，观察注册延迟、队列深度与最老等待时间、重放命中率、冲突率、过期租约、执行未决数、存储失败和结果读取延迟。任务 ID 用于日志检索，避免用作指标标签。
3. 核对现有 Pod 终止宽限期 90 秒与默认执行上限 300 秒的差距。发布前先停止新领取、排空在途任务，或按允许的最长执行和落盘时间调整退出预算。逐服务开放，确认客户端已持久化 ID，再扩大流量。
4. 回滚时先关新 ID 注册，保留原 ID 重放、查询和取结果。调度异常时暂停领取并核对在途任务。保留兼容读取的版本、任务表、历史契约和对象，直到已接收任务处理完且满足承诺的保留期。禁止直接回到会按最近 N 条清理任务的旧版本。
