# PyScripts 异步任务 API 改造计划

> 已实现 REST 和 gRPC 注册、状态与结果接口。使用方法见[用户指南](USER_GUIDE.md#异步任务和断线恢复)，上线和回滚注意事项见[部署指南](deploy/README.md#异步任务升级)。第 7 节保留发布验收清单。

**一个根调用只有一个 UUID。** 对外统一称为 `task_id`，数据库复用 `invocations.id`。同步 REST 的 `request_id`、gRPC 的 `execution.request_id`、Ray 上下文里的 `request_id` 都是同一个值。同步调用由平台生成，异步注册由调用者提供。新的 HTTP 请求、轮询或补交不会生成另一条根调用。内部跨服务子调用仍有自己的调用 ID 和父子关系。

**请求直接交给 Ray，日志随结果交付。** 网关不持久化请求参数。同步调用直接返回结果，异步结果在私有 S3 临时保存。PostgreSQL 只记录调用元数据、请求摘要、结果引用和简短错误。

## 1. 要解决的问题

调用者在发起网络请求前生成并保存一个 UUID。即使注册成功的响应丢失，它也能凭这个 `task_id` 找到任务，或者用同一个 ID 安全地补交。REST 和 gRPC 都提供注册、查状态、取结果三项操作。只有注册能创建任务。

| 操作 | REST | gRPC，以 `demo.add` 为例 |
| --- | --- | --- |
| 注册任务 | `PUT /v1/services/{service_name}/{endpoint_id}/{task_id}` | `DemoTasks.SubmitAdd(AddRequest) → TaskInfo`，ID 放在 metadata |
| 查询状态 | `GET /v1/tasks/{task_id}` | `TaskService.GetTaskStatus(TaskRef) → TaskInfo` |
| 获取结果 | `GET /v1/services/{service_name}/{endpoint_id}/{task_id}/result` | `DemoTasks.GetAddResult(TaskRef) → AddResponse` |

保留现有 `POST /v1/services/{service_name}/{endpoint_id}` 和同步业务 RPC 的签名及取消语义。同步 REST 默认新增等值的 `task_id` 和可空的 `error_detail`，严格旧模型可设 `PYSCRIPTS_SYNC_REST_TASK_ID=false`，同步 gRPC 增加 `pyscripts-task-id` 尾部 metadata。新任务接口独立启用。Hook、`remote_call()` 和业务函数参数不变。`IOType.Rest`、`IOType.Grpc` 仍决定公开渠道，仅声明 `Inner` 或 `Service` 的端点不能直接注册。此轮不增加取消、主动重跑、流式日志或进度百分比。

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

三项操作都传 `Authorization: Bearer <token>`。注册时平台 ID 只出现在路径，请求体与同一接口的同步 POST 完全一致，所有业务字段直接放在顶层。以下请求提交一次加法任务。

```http
PUT /v1/services/demo/add/01942ed5-3b82-7000-8000-123456789abc HTTP/1.1
Authorization: Bearer <token>
Content-Type: application/json

{"a":1,"b":2}
```

首次提交在登记事务完成且 Ray Router 已确认接收后返回 `201 Created`，`Location` 指向状态 URL。重复提交返回 `200 OK` 和当前状态，可能已经完成。查询状态也返回 `200 OK`。状态查询只读元数据，不拉取参数、日志和大结果。以下示例为首次注册响应。

```json
{
  "task_id": "01942ed5-3b82-7000-8000-123456789abc",
  "service": "demo",
  "endpoint": "add",
  "revision": "r102",
  "transport": "REST",
  "status_url": "/v1/tasks/01942ed5-3b82-7000-8000-123456789abc",
  "result_url": "/v1/services/demo/add/01942ed5-3b82-7000-8000-123456789abc/result",
  "status": "RUNNING",
  "created_at": "2026-01-01T10:00:00Z",
  "started_at": "2026-01-01T10:00:01Z",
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

时间使用 UTC。终态后给出去重截止时间。有结果时还会给出结果保留截止时间和可读格式，例如 `["REST", "GRPC"]`。无 gRPC 契约时，相应字段为空。查询结果可重复调用，读取不消费结果。REST 状态响应新增相对路径 `status_url` 和 `result_url`，后者在没有已知 REST 通道时为 null。gRPC TaskInfo 保持原协议。

`GET /v1/services/{service_name}/{endpoint_id}/{task_id}/result` 在读取对象前校验原 Token、服务名和接口名。错配返回 `404 TASK_NOT_FOUND`。读取依据注册时的快照和已生成结果，服务停用、新版变更响应类型或移除接口不影响旧任务取结果。服务被删除后按原策略保留去重记录并返回 `410 TASK_DELETED`。新入口的结果与同步 POST 共用响应模型，包括严格兼容模式。

```json
{
  "task_id": "01942ed5-3b82-7000-8000-123456789abc",
  "service": "demo",
  "revision": "r102",
  "status": "SUCCEEDED",
  "request_id": "01942ed5-3b82-7000-8000-123456789abc",
  "result": 3,
  "error_detail": null,
  "error": null,
  "logs": [],
  "log_bytes": 0,
  "logs_truncated": false
}
```

旧入口 `PUT /v1/tasks/{task_id}` 继续使用 `{"service":"demo","endpoint":"add","params":{"a":1,"b":2}}`。
旧 `GET /v1/tasks/{task_id}/result` 原样返回保存的数据，包含旧版 `endpoint` 字段。接口路径决定解析方式，平台不猜测业务字段含义。两个入口在同一服务和接口下使用相同的参数规范化、请求摘要、登记事务和去重判断。

`GET /v1/catalog` 保留 `rest_task_path`，新增 `rest_submit_path`、`rest_status_path`、`rest_result_path`。
`GET /v1/openapi.json` 按当前活动版本提供独立 REST Schema，POST 与 PUT 复用请求类型，POST 和 GET 结果复用响应类型。旧的通用 `/openapi.json` 以及 gRPC 契约保持可用。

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
    timeout=50,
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
| 网关并发已满或 Ray 无资源 | 429 | RESOURCE_EXHAUSTED | 区分登记前的 `OVERLOADED` 和登记后的 `ADMISSION_REJECTED`，先查原 ID |
| 结果尚未就绪 | 202 + Retry-After | FAILED_PRECONDITION | `RESULT_NOT_READY`，转查状态 |
| 成功或有业务失败响应 | 200 | OK | 返回对应类型，业务失败保留错误摘要和受限的诊断信息 |
| 终态无业务响应、结果方法或格式不匹配 | 409 | FAILED_PRECONDITION | `NO_RESULT` 或 `RESULT_FORMAT_MISMATCH` |
| 注册请求过大 | 413 | RESOURCE_EXHAUSTED | `REQUEST_TOO_LARGE` |
| 指定的结果超出交付上限 | 409 | RESOURCE_EXHAUSTED | `RESULT_TOO_LARGE`，查看其他可读格式 |
| 执行情况不明且没有结果 | 409 | FAILED_PRECONDITION | `OUTCOME_UNKNOWN`，核查业务副作用 |
| 结果已清理，去重记录仍在 | 410 | FAILED_PRECONDITION | `RESULT_EXPIRED`，状态仍可查 |
| 存储暂不可用 | 503 | UNAVAILABLE | 原 ID 重试，不触发重算 |

错误使用稳定的 `error_code`，REST 放在响应体，gRPC 放在尾部 metadata 的 `pyscripts-error-code`。原生 gRPC 未知路径保留 `UNIMPLEMENTED`。注册时 REST 按现有 Hook Schema 校验 JSON，gRPC 校验路由、metadata、尺寸以及已发布描述符对应的请求。校验失败不占用 ID。Worker 仍按锁定的描述符解码。

**状态查询与结果查询分别判断。** 在去重期内，下列三种情况查状态都返回 `200 / OK`。表中错误码针对取结果操作。客户端不能仅凭 `available_formats` 为空就发起新任务。

| 状态响应 | 取结果操作的错误码 | 调用方处理 |
| --- | --- | --- |
| `ACCEPTED` 或 `RUNNING`，无结果 | `RESULT_NOT_READY` | 继续轮询 |
| 原终态不变，`result_expires_at` 已到，可读格式清空 | `RESULT_EXPIRED` | 停止轮询，补交同一 ID 也不会恢复结果 |
| `FAILED` 且 `error_code=OUTCOME_UNKNOWN` | `OUTCOME_UNKNOWN` | 停止自动重试，按业务单号核对外部系统 |

## 3. 注册、防重和执行快照

```mermaid
sequenceDiagram
    participant C as 提交者
    participant G as REST / gRPC 网关
    participant DB as PostgreSQL
    participant R as Ray Router
    participant S as 私有 S3
    C->>G: 提交 task_id 与请求
    G->>DB: 验证归属、摘要和发布版本
    alt 原 ID 与内容相同
        G-->>C: 返回已登记状态
    else 新 ID
        G->>DB: 原子登记 ACCEPTED 和执行快照
        G->>R: 预留 IO 槽位或 Compute 配额
        R-->>G: 一次性凭证
        G->>DB: 校验派发权并写入 RUNNING
        G->>R: 凭证与请求参数
        R-->>G: 确认接收
        G-->>C: 返回注册信息
        R-->>G: 业务结果与有上限的诊断信息
        G->>S: 写入各协议的结果
        G->>DB: 同一事务提交引用与终态
    end
```

[TaskService](src/pyscripts/tasks/service.py) 统一处理两种协议的身份、摘要、注册和读取。

1. 用 Bearer Token 校验有效性，记录 `ApiAccessToken.id`。共享 Token 意味着共享任务读取权。撤销后不能再访问。其他 Token 查状态、取结果或提交同 ID 均返回不可见。
2. 摘要覆盖版本、协议、目标和请求。REST 目标为服务名和接口 ID，JSON 对象递归排序，保持数组顺序，拒绝重复键和非有限值。gRPC 使用完整方法路径和原始 protobuf 字节。摘要不包含 Token 或服务当前配置。
3. 优先查询已登记 ID。相同摘要只返回原状态，不更新版本与到期时间。内容不同返回冲突。即使停止服务、关闭新任务或缺少 S3，仍可查询旧 ID。同步调用 ID 没有异步归属，禁止被注册覆盖。
4. 新 ID 要求网关有空闲并发额度且具备 S3 结果存储。按已发布协议校验参数和生产配置。gRPC 描述符在事务外读取、校验摘要并缓存，登记时再次校验契约 ID。以 `task_requests.task_id` 主键和 `INSERT ON CONFLICT` 裁决并发，唯一胜者创建调用记录与执行快照。事务失败不派发。
5. `invocations.id` 即任务 UUID，记录服务、Revision、Endpoint、协议、状态与时间。`invocation_executions` 固定 `runtime_profile_version_id`、环境与制品摘要、执行类型和 `config_version_id`。参数与只读配置快照只经过执行链路。配置发布、回滚或服务停用不会重新绑定已登记请求。
6. `task_requests` 记录所有者、摘要、契约、目标、时间、结果格式和人工核查标志。`dispatch_id` 只授予本次登记的执行者写入权，终态时清空。另一个进程不能接管任务，也没有输入可供恢复。没有领取循环、队列计数或定时续租。

## 4. 直接派发和故障处理

[TaskDispatcher](src/pyscripts/tasks/dispatcher.py) 以独立协程持有注册和执行过程，客户端的超时或断线只结束本次等待。同步和异步共用 [ClusterScheduler](src/pyscripts/cluster_scheduler.py)、Ray Router、IO Actor、Compute Task 及结果编码逻辑。

- `ACCEPTED` 表示登记完成、正在等待资源。默认每个进程最多同时处理 32 个异步任务，包含资源等待和结果写入。等待 IO 槽位或 Compute 提交配额受 `PYSCRIPTS_ACTOR_QUEUE_TIMEOUT_SECONDS` 限制。未消费的凭证自动释放。
- 在持有派发权时更新为 `RUNNING`，再将请求送入 Ray。Router 消费一次性凭证，创建本次执行并单独确认接收。网关收到确认才返回首次注册成功，无需等待业务执行。因状态在发送前写入，轮询看到 `RUNNING` 不能证明业务代码已经开始执行。
- 获取资源后的执行预算取接口 `@hook(time_out=...)` 或全局超时，包含 Ray 调度和冷启动。确认取消才记 `TIMED_OUT / EXECUTION_TIMEOUT`。同步接口继续遵循原来的请求超时和取消语义。

| 故障 | 处理 |
| --- | --- |
| 登记前并发已满、Ray 未就绪或未配置 S3 | 拒绝新 ID。先查状态，确认未登记后可按原请求退避补交 |
| 已登记，资源预留明确失败 | 记录 `ADMISSION_REJECTED`、`ADMISSION_TIMEOUT` 或 `ADMISSION_FAILED`，未运行 Hook，原 ID 只返回终态 |
| 登记后进程消失、派发确认丢失、取消未确认或结果回传中断 | 记录 `FAILED / OUTCOME_UNKNOWN`，保留人工核查和回收保护。禁止自动重跑 |
| 已确认执行结束，写结果失败 | 只重试写入。连续失败后尽可能记录 `RESULT_STORAGE_FAILED`，短暂停止接收新 ID。即使没有业务结果也可能已产生副作用 |
| 终态提交响应丢失 | 旧写入者无法覆盖终态，按 ID 重新读取即可 |

后台每 15 秒检查 `check_after`。登记时限为资源等待预算加 30 秒，派发时改为执行预算加 90 秒，给取消和结果写入预留时间。超期检查只关闭遗留状态，绝不取回输入。重启后可能需要等到这个时间才能判断任务失联。管理员通过待核查列表核对 Ray 和外部系统，确认后记录操作人和时间，任务仍为失败。核查前禁止删除相关服务、回收环境或清除该 ID。

## 5. 结果与日志

- 同步结果直接交付。异步调用只执行一次 Hook，按声明的协议分别生成 REST JSON 和 gRPC 二进制结果。可用格式由 `available_formats` 指示，单个格式失败记录在 `format_errors`。输出不符合契约时尽量返回同类型的失败响应和日志。默认请求和每种结果各上限 4 MiB，gRPC 还受收发上限约束。
- 新任务结果统一保存在私有 S3 前缀 `<artifact_prefix>/private-tasks/`。`task_payloads` 仅存结果对象键、长度和 SHA-256。仅为兼容旧数据保留内联读取。读取先校验归属、期限、协议与方法，再校验内容长度和摘要。状态查询不读对象。
- `task_objects` 在上传前登记孤儿回收时间。独立随机键避免失败重试覆盖已提交的数据。挂载引用与写入终态同事务完成。未挂载对象一小时后可回收。批量删除每次最多 500 个，失败项退避。数据库事务不等待 S3 或 Ray 网络请求。
- stdout 与 stderr 默认共用 64 KiB，按 UTF-8 截断，限制碎片数，超过上限后丢弃后续输出。错误详情另限 16 KiB，包含文件名、行号和异常信息，省略绝对栈路径、源码和局部变量。REST 使用 `error_detail`，生成的 gRPC 响应沿用 `execution.logs` 追加一条 STDERR。对常见凭据和配置字符串做掩码，脚本仍须避免输出敏感数据。
- 新调用不写 `invocation_logs`。跨服务追踪仅保留调用关系、版本和耗时等元数据。库内错误摘要取首行，最多 512 字符。Web 保留同步历史条数设置与旧日志读取能力。
- 自终态起默认保留结果 24 小时，状态和去重记录 7 天。到期后立即拒绝结果读取，后台分批清除引用和对象。显式删除服务会提前删除结果并保留 ID 占用标记。同步历史按接口保留最近 100 条已完成记录，可调整为 1–10000 条。
- 状态检查、数据库清理与对象回收独立运行。监控区分等待资源、执行中、待核查和最近派发时间。S3 故障会影响依赖该存储的操作，异步存储不可用本身不会关闭同步入口。

## 6. gRPC 契约发布与历史路由

现有 [生成器](src/pyscripts/contracts/generator.py) 按历史 descriptor 计算业务契约版本，[构建器](src/pyscripts/contracts/builder.py) 校验 Artifact 内的 Proto 与描述符一致，[路由表](src/pyscripts/grpc_gateway/registry.py) 同时管理活动和历史任务路径。

1. **独立生成任务契约包**。从已发布的 `service.proto` 和 descriptor 派生第 2 节的两个文件。用 `protoc` 验证所有依赖和 Stub，将三部分源码打成自包含的 `task-proto.zip`。按业务 schema digest 和任务 API 版本复用，记录完整签名、方法映射及摘要。保持原 `proto.zip`、Artifact 和历史字段号不变，任务服务不参与原生成器的破坏性变更判定。
2. **升级现有服务**。存量契约在首次下载任务包时生成并缓存，无需重新发布。新发布在激活前校验任务包，构建失败不影响已运行的同步 RPC。重启读取已发布产物，无需重新生成。
3. **发现与下载**。扩展 `/v1/catalog` 和契约元数据，公布实际启用的任务路径、提交与取结果 RPC、公共状态 RPC、`task_proto_bundle_url`。使用 `/v1/contracts/{contract_id}/task-proto.zip` 下载对应版本。状态中的 `contract_id`、`grpc_result_method` 可定位旧契约。可单独获取 `/v1/pyscripts_tasks/v1/tasks.proto`。
4. **路由分工**。在现有单个 `GenericRpcHandler` 内区分同步调用、注册、状态、结果。全局状态路径常驻。注册路径仅允许活动目标接收新 ID，旧路径只允许重放已有任务。结果路径按任务绑定的服务、Endpoint、契约主版本和方法校验后返回已存字节，不调用调度器。错误方法即使输入参数相同也不可读取结果。
5. **更新和重启**。原子刷新活动路由和保留期内的历史任务路径，合并相同兼容路径，按任务记录决定读取版本。刷新滞后时，提交前仍在数据库事务里核对目标。扩展服务激活的路径冲突检查，保留平台命名空间。升级到新主版本、停服、重启和结果过期都要覆盖测试。

## 7. 实施与发布验收清单

| 场景 | 验收目标 |
| --- | --- |
| PostgreSQL 并发登记、不同请求共用 ID、超量提交 | 同 ID 只有一个派发者，冲突不覆盖，网关超载时新 ID 不入库 |
| REST 与 gRPC、IO 与 Compute、双协议取结果 | 方法与类型保持兼容，首次确认后返回，结果可重复读取 |
| 参数校验失败、等待资源时客户端断线、派发回复丢失、取消未确认 | 参数不入库或上传，断线不取消执行，未知结果不重跑 |
| 修改配置、停服、重启、历史数据库升级、旧版按条数清理 | 保留快照与旧结果，旧挂起任务转待核查，旧同步客户端仍可使用 |
| 日志洪峰、多字节字符、异常和跨服务调用 | 捕获受限，错误摘要与详情分开，新日志不入库，子服务输出不外泄 |
| S3 未配置、连续写入失败、部分删除失败、过期及撤销 Token | 保护同步入口，结果不越权读取，不因存储失败重新执行 |
| 管理端检索、核查、监控和清理 | 能定位超过首屏的待核查任务，确认可审计，异常清理不阻塞状态检查 |

回归覆盖见 [REST 新旧路径测试](tests/test_rest_task_routes.py)、[任务测试](tests/test_tasks.py)、[升级和故障测试](tests/test_task_upgrade.py) 与 [Router 测试](tests/test_service_router.py)。生产升级前先备份并排空旧网关，使用单副本和 Recreate。详见[升级与兼容回退](deploy/README.md#异步任务升级)和 [CodeConfig](deploy/CODECONFIG.md#异步任务)。
