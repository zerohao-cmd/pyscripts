# 用户使用指南

本文介绍平台部署后的日常使用，不涉及集群安装。尚未部署请先看
[部署指南](./deploy/README.md)，完整脚本规范见 [Hook 接入规范](./pyproject_interface.md)。

首次使用按这条顺序操作：**登录 → 创建运行环境 → 准备脚本 → 注册并发布服务 → 创建 Token → 调用和查看结果**。
只需要调用现有接口的用户，可以直接阅读第 6、7 节。

编写业务脚本时，打开网关的 `/api-docs/hook`。教程从本地测试和发布开始，包含配置、内部编排、跨服务授权、超时和常见错误。
可以在 `/api-docs/hook/examples` 下载带测试的示例项目，也可以直接查阅[仓库中的教程和源码](./docs/README.md)。

## 1. 进入平台

向部署人员获取管理页面地址和业务 HTTP/gRPC 地址，确认组织账号已加入 Authentik 中的平台管理员组（默认 `pyscripts-admin`）。

1. 打开管理页面，点击「使用 Authentik 登录」，在 Authentik 完成身份验证。
2. 返回控制台后，在左下角确认当前用户名。若提示登录未获授权，请联系管理员检查组成员和应用访问权限。
3. 使用完毕后点击「退出」结束当前控制台会话。共享设备上还需退出 Authentik，否则下次可能自动登录。

管理会话最长 8 小时。期间平台自动续期，达到 8 小时上限或刷新令牌失效后需重新登录。
平台每 5 分钟复查一次管理员组权限，空闲会话在下次访问时复查。
如果已被移出管理员组，复查时会退出控制台。若暂时无法连接 Authentik，管理操作会暂停，
连接恢复后可重新检查登录状态。
业务 REST 和 gRPC 调用仍需 API Token。`/api-docs` 公开展示接口参数、返回值和调用方式，无需登录。

## 2. 创建运行环境

进入“运行环境”，点击“创建环境”，填写：

| 字段 | 如何填写 |
| --- | --- |
| 标签名称 | 如 `default`、`data-default`；业务仓库引用这个名称 |
| Python | 当前默认集群使用 `3.12`，必须与所选 Worker 的解释器匹配 |
| Worker 类型 | 选择平台发现的容器类型，如 `default`；由运维提供，不能在页面修改 |
| 依赖锁定 | 每行一个精确版本，如 `httpx==0.28.1`；无第三方依赖可留空 |
| PyPI 来源 | 官方源、自定义 PyPI server 或平台私有源 |
| 导入校验 | 每行一个需要测试导入的模块，如 `httpx`；无额外模块可留空 |

点击“创建并校验”，等待临时 Ray 环境安装并验证。首个通过校验的环境版本会自动激活。
失败时查看版本上的错误原因，修正依赖或包源后重新创建版本。

使用私有源时：

- 自定义地址填写 Simple Index，例如 `http://pypi.example.internal:12341/simple/`，Ray Worker 必须能够访问。
- devpi 填写完整索引地址，例如 `http://pypi.example.internal:12342/shrx/pkg/+simple/`；已有的 `/simple/` 和 `/+simple/` 后缀会保留，省略索引后缀时默认补全 `/simple/`。
- 自定义地址不能放用户名和密码；需要认证请选择“平台私有源”，由部署人员配置凭据。
- 环境依赖使用 `包名==版本`，不要写成 `>=` 或未固定版本的包名；URL 依赖必须包含 `#sha256=`。

Python 层标签和 Worker 类型不是同一个概念：标签定义 Python 依赖，Worker 类型选择运行容器。
Hook 包由平台分发，不要求在环境中重复安装；使用 `ArrowTable` 的业务环境则需要提供 `pyarrow`。
填写另一个 Python 版本不会自动更换 Worker 的解释器。

## 3. 准备业务脚本

下面使用无额外依赖的 `default` 环境，建立一个名为 `demo` 的服务。
Git 仓库根目录放两个文件：

```text
demo/
├── pyproject.toml
└── main.py
```

`pyproject.toml`：

```toml
[project]
name = "demo"
version = "0.1.0"
requires-python = ">=3.12,<3.13"
dependencies = ["pyscripts-hook"]

[tool.pyscript]
spec_version = 2
runtime = "default"
module = "main"
```

`main.py`：

```python
from sc_hook import IOType, Int64, hook


@hook(io_types=[IOType.Inner])
def add_compute(a: Int64, b: Int64) -> Int64:
    print(f"compute: {a}+{b}")
    return a + b


@hook(io_types=[IOType.Rest, IOType.Grpc])
async def add(a: Int64, b: Int64) -> Int64:
    print(f"io: a={a}, b={b}")
    return await add_compute.remote_call(a, b)
```

将文件提交并推送到 Git 仓库。关键规则：

- 接口由 `@hook` 和类型注解定义，不再在 TOML 中声明 Endpoint。
- `async def` 为 IO，普通 `def` 为 Compute；参数和返回值必须有受支持的类型注解。
- `IOType.Rest` / `IOType.Grpc` 开放对应公共接口；`IOType.Inner` 只供同一服务 Revision 内部调用。
- `await endpoint.remote_call(...)` 只允许在 Hook IO 函数执行期间使用，用于等待内部任务结果。
- 函数参数展平传入；服务保持无状态，不依赖请求之间共享的可变全局变量。
- `runtime = "default"` 跟随标签的活动版本，不必手动填写环境版本号。
- `module = "main"` 对应根目录 `main.py`；多个模块使用 `modules = ["module_a", "module_b"]`，两者不能同时设置。

业务开发环境需要能导入 `sc_hook`，可从你们的包源安装 `pyscripts-hook`。
本地可用 `asyncio.run(add(1, 2))` 验证返回 `3`；这只验证本地逻辑，不等于远程调度已通过测试。

### 设置单个接口的请求超时

从 `pyscripts-hook 0.2.2` 起，可在 IO 或 Compute 接口的 `@hook` 中填写 `time_out`，单位为秒。

```python
from sc_hook import IOType, Int64, hook


@hook(io_types=[IOType.Rest, IOType.Grpc], time_out=30)
async def echo(value: Int64) -> Int64:
    return value
```

示例中的 REST 和 gRPC 请求均使用 30 秒。可以填写正数小数，如 `0.5`。
省略参数或填写 `None` 时继承 CodeConfig 的 `PYSCRIPTS_INVOCATION_TIMEOUT_SECONDS`，默认 300 秒。
接口可以设置更短或更长的时间。发布并激活新版本后，在「服务 → 概览 → Endpoint」查看生效值和来源。
Web 管理端只读显示，修改接口超时需重新发布代码。

超时从网关调用调度器开始计时，包括调度等待和脚本执行。客户端设置的更短等待时间仍然有效。
内部 `remote_call` 同时受被调接口超时和上游剩余时间限制。根请求超时后 REST 返回 HTTP 504，
gRPC 返回 `DEADLINE_EXCEEDED`，调用记录标为 `TIMED_OUT`。超时前已产生的外部副作用可能保留。

## 4. 注册与发布服务

进入“服务”，点击“注册服务”：

1. 服务名称填 `demo`。名称以小写字母开头，总长 2–64 个字符，可含数字、下划线和连字符；创建后不可修改。
2. 填写 HTTP/HTTPS Git 仓库地址，不支持 SSH 或本地路径。私有仓库的读取权限由部署人员配置。
3. 选择跟踪分支，如 `main`；留空跟随仓库默认分支。
4. 首次建议选择“手动发布”，注册后打开服务详情。
5. 点击“同步并发布”，再确认“同步并发布”，等待校验和构建完成。

平台自动读取仓库中的运行环境、检查 Python/依赖兼容性、发现 Hook 接口，并生成
Revision、Artifact、digest 和 gRPC Proto。无需手动上传这些文件或指定 Revision。
发布成功后查看服务状态、Endpoint 和发布历史；本例的公共接口是 `add`，内部 `add_compute` 不公开给调用者。

### 跨服务调用

例如，服务 `order-api` 需要调用 `math-core` 的加法接口。两边都使用 `pyscripts-hook>=0.2.1,<0.3`。先发布目标服务 `math-core`。

```python
from sc_hook import IOType, Int64, hook

@hook(io_types=[IOType.Service])
def add(a: Int64, b: Int64) -> Int64:
    return a + b
```

在调用方 `order-api` 中引用目标服务。可以把代理放在模块顶层，导入时不会连接集群。

```python
from sc_hook import IOType, Int64, hook, service

math = service("math-core")

@hook(io_types=[IOType.Rest, IOType.Grpc])
async def total(a: Int64, b: Int64) -> Int64:
    return await math.add.remote_call(a=a, b=b)
```

1. 发布调用方，打开 **服务 → math-core → 概览 → 跨服务调用**。在 `add` 下勾选 `order-api`，点击「保存授权」。新接口默认拒绝所有调用方。
2. 通过 REST 或 gRPC 调用 `order-api.total`。传入 `a=1`、`b=2` 时应返回 `3`。业务 Token 只用于入口鉴权。上例的 `math-core.add` 不出现在公共 API 文档中。
3. 在「最近调用」中打开根请求，展开「跨服务调用」查看下游耗时、状态、代码、运行环境、配置版本。跨服务子调用只记录元数据，子服务输出不会返回给上游。需要撤权时，取消勾选并保存。

只有异步 IO Hook 可以发起调用。目标可以是异步 IO 或同步 Compute。若端点 ID 带连字符，使用 `await math["add-one"].remote_call(value=1)`。每次根请求首次调用下游时固定该服务的版本，后续调用仍会检查服务状态和授权。停服或撤权后，已开始的调用可以完成，新的调用会被拒绝。查看 [调用约束与错误码](./pyproject_interface.md#跨服务-remote_call)。

### 服务配置

脚本可以使用 [SDK 中的 `@config` 示例](./pyscripts_hook/README.md#service-configuration) 声明字段。只在 Hook 执行时读取实例属性。首次同步后，打开「服务 → 发布历史 → 去配置」，填写所有生产值并确认「保存并激活该版本」。源码中的默认值只供显式本地测试使用。生产配置用于普通业务参数，请勿写入密码或令牌。

- **多个配置类**可以放在同一模块或不同模块。管理端按类名和模块分组，例如 `DatabaseConfig.host` 和 `CacheConfig.host` 可分别填写。所有组共用一个配置版本，保存和回滚都作用于整组。使用 `pyscripts-hook>=0.2.3,<0.3`。
- **从单类升级**时，保留原模块、类名、字段名及类型，管理端会带入当前生产值。补齐新增组后再激活。已有单类服务无需改写。若发布历史提示 SDK 约束不兼容，重新发布前先更新项目依赖。
- **改值**。打开「服务 → 配置」选择活动版本。字符串留空时请明确勾选「使用空字符串」。整数支持 0 和负数。保存后新调用立即使用新值，无需发布代码或重启 Worker。已开始的调用及其子调用保留原值。
- **改字段**。新增或改类型后，新代码停在 READY，线上版本不变。若任意原有配置类消失，先检查模块顶层导入和 `[tool.pyscript].modules`。只有在确实要删除该类时才确认移除。移除单个普通字段且保留原类时仍可自动激活。
- **回滚**。在「配置历史」查看差异，模块名、类名、字段和类型都匹配时可复制旧值生成新版本。需要同时恢复代码、环境和配置时，在「发布记录」选择「恢复发布」。恢复发布涉及移除配置类时，页面会列出具体类名并要求确认。已退休环境不能直接恢复，恢复到其他可用环境版本会将该代码固定到对应环境。停服期间保存和回滚不会启动服务。
- **排查**。打开调用记录查看配置编号和 ID。如果保存时断线，重新加载页面并核对生效版本。遇到版本冲突时草稿会保留，请先核对变更。

### 其他服务操作

| 操作 | 效果 |
| --- | --- |
| 同步并发布 | 拉取目标分支最新 commit，服务未停止且配置就绪时自动激活新版本 |
| 停止 | 拒绝新的业务调用，保留当前活动 Revision；不以强行终止在途调用代替排空 |
| 启动 | 恢复已停止服务的当前活动 Revision，不拉 Git、不重新构建 |
| 发布历史中的“激活” | 把一个 READY Revision 切换为活动版本 |
| 设置 | 修改仓库、跟踪分支、更新策略和 Endpoint 调用记录保留数量 |
| 删除 | 先停止并等待在途调用结束，再输入服务名确认；删除服务及其版本、配置、发布记录、契约、调用记录和日志，不可在页面恢复 |

**停止后发布新代码只创建 READY Revision，不会自动启动。**
直接点击“启动”恢复的是此前的活动版本；要上线新代码，先在发布历史中激活目标 READY Revision，再点击“启动”。
如果从未有活动版本，也需要先发布并激活。

修改 Git 地址或分支不会立即切换正在运行的代码，下一次成功发布后才生效。
同一 Git commit 的重复同步复用已有 Revision，修改代码后应先提交并推送。

## 5. 更新代码与环境

### 手动或 Webhook 更新代码

手动更新：提交并推送代码，然后点击“同步并发布”。

Webhook 更新：

1. 在“服务 → 设置”把更新策略设为 Webhook 并保存。
2. 点击“生成地址”，复制链接到 Gitea/GitLab 仓库的 Push Webhook，使用 JSON 请求体。
3. 推送目标分支后，在发布历史确认新 Revision 已成功上线。

Webhook 地址含密钥，不要公开。地址遗失可“轮换令牌”重新生成，并同步修改仓库配置；旧链接失效。
Git 服务器必须能访问此链接；如果生成的是错误内网地址，请让部署人员设置公开访问域名。
Webhook 接受通知不代表发布成功，后台失败需要运维查看控制面日志并手动补发。

页面虽然有“定时检查”，当前未接入周期性 Git 同步，请使用手动或 Webhook。

### 更新运行环境

点击环境标签名称或任意版本行，可查看该版本的完整依赖配置、已解析依赖、包源地址、导入检查及校验结果。

在标签卡片点击“新版本”，默认载入最新版本的配置，未激活或校验失败的版本也可作为修改基础。
也可以在历史版本详情中点击“基于此版本创建”，或在新版本表单的“基于版本”中选择其他版本。
切换基础版本会重新载入配置；修改并提交后生成新版本，旧版本配置保持不变。新版本通过校验后，点击“激活”。
系统先检查跟随此标签的 Revision 是否兼容，全部通过才切换；在途请求保持原执行快照。
依赖不兼容时不能强行激活，应修改业务依赖约束或环境版本。

页面“服务引用”按服务统计，不按 Endpoint 数量统计。正在被引用或仍有执行的环境版本不能停用；
活动版本也不能直接停用。需要先激活兼容的新版本并处理旧引用，等待旧执行结束。

## 6. 创建和管理 API Token

管理员进入“API Token”，填写用途名称，如 `demo-client`，点击“创建 Token”。
立即复制保存完整 `pst_...` 值；刷新/关闭后不能再次找回，列表只展示前缀。

- 一个有效 Token 可以调用所有已启动的公共接口，不提供每服务权限。
- Token 放在 HTTP Header 或 gRPC metadata，不放在业务参数中。
- 点击“删除”后立即失效，并从列表移除；调用者必须更换 Token。
- Token 不提交 Git、不打印到脚本日志；不受信任网络使用 HTTPS/TLS。

## 7. 调用接口

调用者先打开平台 `/api-docs`，选择服务查看参数、返回结构、REST 路径和 gRPC 信息。
文档可公开查看，**执行接口仍需要 Token**。公共调用地址由部署人员提供，不是 Ray Client 地址。

| 调用方式 | Web 文档 | 使用场景 |
| --- | --- | --- |
| REST 同步 | `/api-docs/rest` | POST 直接返回执行结果 |
| REST 异步 | `/api-docs/rest/async` | PUT 登记，GET 查询和取结果 |
| gRPC 同步 | `/api-docs/grpc` | 使用原业务 RPC |
| gRPC 异步 | `/api-docs/grpc/async` | 使用任务 Proto 和原业务请求类型 |

管理端展开服务的 Endpoint，可直接跳转到相应文档。文档链接支持 `?service=demo&endpoint=add`。
客户端生成工具可读取 `GET /v1/openapi.json`。该公开文档随活动版本更新，只包含 REST 业务接口和全局状态接口。
`GET /openapi.json` 继续描述网关的通用路由和管理接口。

### REST 同步

本例请求体为 `{"a":1,"b":2}`，键直接对应函数参数，不加 `params` 包装，也不加入 `pyscripts_token`。
在 Bash 中交互输入 Token 后调用；把地址替换为实际入口：

```bash
read -r -s -p 'API Token: ' PYSCRIPTS_TEST_TOKEN
curl --fail-with-body 'http://127.0.0.1:8000/v1/services/demo/add' \
  -H "Authorization: Bearer ${PYSCRIPTS_TEST_TOKEN}" \
  -H 'Content-Type: application/json' \
  --data '{"a":1,"b":2}'
unset PYSCRIPTS_TEST_TOKEN
```

响应不是裸数字，而是执行结果对象：

| 字段 | 说明 |
| --- | --- |
| `task_id` / `request_id` / `service` / `revision` | 定位调用及实际代码版本 |
| `status` / `error` | `SUCCEEDED` 或 `FAILED`，以及业务异常信息 |
| `result` | 业务返回值，本例成功时为 `3` |
| `logs` | 输出列表，含 `sequence`、`stream`、`content`、`emitted_at` |
| `log_bytes` / `logs_truncated` | 捕获字节数及是否达到上限而截断 |

业务异常可以以 HTTP 200 和 `status="FAILED"` 返回，不能只检查 HTTP 状态码。
认证、调度或超时等错误则可能返回非 2xx 和 `detail`。请求必须是 JSON 对象，不要二次编码成字符串。

### gRPC 同步

1. 从公开文档或服务详情点击“下载 Proto”，解压到客户端目录 `proto/`。
2. 使用所需语言的工具生成客户端。平台只提供 Proto，不提供 SDK 安装包。
3. 使用实际 Proto 中的 Service/RPC 调用，附加 `authorization` metadata，并检查 `execution.status`。

Python 客户端在自己的虚拟环境安装生成工具，然后编译；替换下方实际 Proto 路径：

```bash
python -m pip install grpcio grpcio-tools
mkdir -p client
PYSCRIPTS_PROTO_FILE='proto/实际生成的包名/v1/service.proto'
python -m grpc_tools.protoc -I proto \
  --python_out=client --pyi_out=client --grpc_python_out=client \
  "$PYSCRIPTS_PROTO_FILE"
```

生成工具和 Stub 使用方式见 [gRPC Python 指南](https://grpc.io/docs/languages/python/quickstart/)。
将 `client/` 加入客户端 Python 模块搜索路径，按实际生成包导入 `service_pb2` / `service_pb2_grpc`。
本例 Service 为 `DemoService`、RPC 为 `Add`、请求为 `AddRequest`：

```python
response = stub.Add(
    service_pb2.AddRequest(a=1, b=2),
    metadata=(("authorization", "Bearer pst_..."),),
    timeout=30,
)
```

`stub` 用生成的 `DemoServiceStub(channel)` 创建。受信任明文测试入口用
`grpc.insecure_channel("host:50051")`；TLS 入口用部署人员提供的域名和 TLS Channel。
生成包名包含服务身份，必须使用下载得到的真实目录，不能直接复用其他服务的 Stub。

本例标量返回值在 `response.result`，状态/错误/日志在 `response.execution`。
Struct 返回值的业务字段直接位于 Response 中，不统一包成 `result`。
`execution.status` 使用 `PYSCRIPTS_EXECUTION_STATUS_SUCCEEDED` / `PYSCRIPTS_EXECUTION_STATUS_FAILED` 枚举；
业务失败可能正常返回 Response，连接、认证或超时则可能抛出 `grpc.RpcError`。
接口变化后重新下载并核对 Proto，破坏性变化需要更新客户端；当前没有 streaming 接口。

### 异步任务和断线恢复

需要在连接中断后确认执行情况时，请使用异步接口。每次业务操作生成一个 UUID，例如 Python 的 `str(uuid.uuid4())`。**先将业务单号、UUID、提交协议和原始请求保存到调用方的持久存储，再注册**。后续请求沿用同一个 API Token。

| 操作 | REST | gRPC 示例 |
| --- | --- | --- |
| 注册 | `PUT /v1/services/{service_name}/{endpoint_id}/{task_id}` | `DemoTasks.SubmitAdd(AddRequest)` |
| 查询 | `GET /v1/tasks/{task_id}` | `TaskService.GetTaskStatus(TaskRef)` |
| 取结果 | `GET /v1/services/{service_name}/{endpoint_id}/{task_id}/result` | `DemoTasks.GetAddResult(TaskRef)` |

### REST 异步

#### 1. PUT 注册任务

将保存的 UUID 放在路径中。请求体与该接口同步 POST 相同，无参数时传 `{}`。
如果业务函数有名为 `task_id`、`service`、`endpoint` 或 `params` 的参数，按原名放在 JSON 顶层。

```bash
base="http://127.0.0.1:8000"
id="${TASK_ID:?需要已保存的任务 UUID}"
task="$base/v1/services/demo/add/$id"
auth="Authorization: Bearer ${PYSCRIPTS_TEST_TOKEN:?缺少 API Token}"
curl -i -X PUT "$task" -H "$auth" -H 'Content-Type: application/json' \
  --data '{"a":1,"b":2}'
```

首次返回 `201`，相同请求重交返回 `200`。两者都返回 TaskInfo，响应头 `Location` 指向查询地址。
下面只列出轮询需要的部分字段。

```json
{
  "task_id": "01942ed5-3b82-7000-8000-123456789abc",
  "status": "RUNNING",
  "status_url": "/v1/tasks/01942ed5-3b82-7000-8000-123456789abc",
  "result_url": "/v1/services/demo/add/01942ed5-3b82-7000-8000-123456789abc/result",
  "available_formats": [],
  "retry_after_ms": 1000
}
```

#### 2. GET 查询状态

```bash
curl -i "$base/v1/tasks/$id" -H "$auth"
```

状态响应仅包含元数据。按 `retry_after_ms` 等待并轮询，直到任务到达终态。即使注册响应丢失，只要有原 ID 和原 Token，仍可通过这里找回 `result_url`。REST 链接是相对于网关根地址的路径。只有 `available_formats` 包含 `REST` 才能读取 REST 结果。

#### 3. GET 获取结果

```bash
curl -i "$task/result" -H "$auth"
```

`200` 返回与同步 POST 相同的执行结果结构，业务失败时请检查 `status`、`error` 和日志。
服务升级、停用或新版移除接口后，使用原服务名和接口名读取登记时的结果。服务被管理员删除后返回 `410 TASK_DELETED`。
尚未就绪返回 `202 RESULT_NOT_READY`，结果过期返回 `410 RESULT_EXPIRED`，Token 归属或目标接口不符返回 `404 TASK_NOT_FOUND`。

#### 旧调用兼容

旧注册接口 `PUT /v1/tasks/{task_id}` 继续接受 `{"service":"demo","endpoint":"add","params":{"a":1,"b":2}}`。
原 `GET /v1/tasks/{task_id}/result` 保留原始响应及其 `endpoint` 字段，两套路径共享幂等记录，切换入口无需生成新 ID。
目录中的 `rest_task_path` 保持原义。新客户端使用 `rest_path`、`rest_submit_path`、`rest_status_path`、`rest_result_path`。

### gRPC 异步

在 Web 的 gRPC 文档中下载任务 Proto 包，或读取 `GET /v1/catalog` 的 `task_proto_bundle_url`。解压后在根目录用 `python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. $(find . -name '*.proto')` 生成 Python Stub。按压缩包内路径导入 `service_pb2` 和 `task_api_pb2_grpc`，公共类型从 `pyscripts_tasks.v1` 导入。已有同步客户端请保留旧 Proto 的字段编号。

```python
import time
from pyscripts_tasks.v1 import tasks_pb2, tasks_pb2_grpc

jobs = task_api_pb2_grpc.DemoTasksStub(channel)
control = tasks_pb2_grpc.TaskServiceStub(channel)
auth = (("authorization", "Bearer " + token),)
ref = tasks_pb2.TaskRef(task_id=task_id)
info = jobs.SubmitAdd(
    service_pb2.AddRequest(a=1, b=2),
    metadata=auth + (("pyscripts-task-id", task_id),),
    timeout=50,
)
while info.status in (tasks_pb2.ACCEPTED, tasks_pb2.RUNNING):
    time.sleep(info.retry_after_ms / 1000)
    info = control.GetTaskStatus(ref, metadata=auth, timeout=5)
if "GRPC" in info.available_formats:
    result = jobs.GetAddResult(ref, metadata=auth, timeout=10)
    print(result.execution)
else:
    print(info.error_code, info.format_errors)
```

### 两种协议的重试和异常处理

- 网关保存请求摘要与执行版本，直接把参数交给 Ray。Ray 确认接收后首次注册返回 HTTP 201。网关不会持久化请求参数，重启后也不会恢复排队或重跑。响应丢失时先查原 ID，若尚未找到可用原 ID 和原请求补交。相同请求返回 200 和当前状态，gRPC 两种情况均返回 TaskInfo。REST 忽略对象键顺序，gRPC 需保持提交方法和请求字节一致。改参数、目标或协议补交会触发 `TASK_ID_CONFLICT`。
- `ACCEPTED` 和 `RUNNING` 期间可按 `retry_after_ms` 轮询。客户端超时或断线不会取消已登记任务。尚未就绪时取结果返回 HTTP 202 或 gRPC `FAILED_PRECONDITION`。终态按 `available_formats` 取结果，双协议接口支持交叉读取，记得检查业务状态。
- 网关并发已满时返回 429，未配置 S3 或 Ray 不可用时返回 503。先用原 ID 查询。若尚未登记，可退避后按原协议原样补交。若已经登记，原 ID 永远只返回保留期内的记录。结果写入失败会显示 `RESULT_STORAGE_FAILED`，脚本可能已经执行，先核查业务系统。
- 默认任务结束后，结果可重复读取 24 小时，状态和 ID 去重记录保留 7 天。以状态中的到期时间为准。过期、冲突或 `OUTCOME_UNKNOWN` 时停止自动补交，核对外部副作用。新业务操作始终使用新 ID。撤销 Token 后无法再访问原任务。
- `task_id`、执行记录 ID 和 `execution.request_id` 为同一个 UUID。原同步 POST 和同步 RPC 仍由网关生成 ID，只能在管理端查调用记录。同步调用不会自动变成可重放的异步任务。脚本的同名参数仍是普通业务字段。严格限制同步 REST 响应字段的客户端可由管理员设置 `PYSCRIPTS_SYNC_REST_TASK_ID=false`，保留原有 `request_id`，省略新增的 `task_id`、`error_detail`。
- 等待 IO 槽位或 Compute 提交配额时保持 `ACCEPTED`。拿到配额后进入 `RUNNING`，按接口的执行超时计时。Ray 实际调度、冷启动和函数执行都可能占用此时间。超时后无法确认取消的任务标记为 `OUTCOME_UNKNOWN`，请先核查下游影响。

## 8. 查看调用记录和日志

打开“调用记录”或“服务 → 最近调用”，查看任务 ID、状态、耗时、版本、错误摘要和跨服务调用关系。管理端不展示异步任务的业务参数或结果。遇到“待核查”时，先确认对应的 Ray 工作已结束并检查下游影响，再点击“确认已结束”解除回收保护。此操作不会重跑任务或改变失败状态。

新调用的 stdout、stderr 与错误详情只随执行结果交付。同步调用直接读取响应，异步调用在有效期内使用原 API Token 读取结果。平台不另存日志副本，历史日志仍能在管理端查看直至到期。

- Python 输出默认合计最多 64 KiB，日志带 UTC 时间，超过容量或分块限制时 `logs_truncated=true`。原生库和子进程直接写文件描述符的内容不在捕获范围内。
- 错误摘要为首行最多 512 字符。详细错误另限 16 KiB，REST 见 `error_detail`，gRPC 见 `execution.logs` 末尾的 STDERR。请勿在异常和输出中打印凭据、私密参数或业务数据。
- “服务 → 设置 → 调用记录”可按接口设置同步历史保留数量，默认 100 条，范围 1–10000。后台默认每 5 分钟分批清理。调低保留数会立即触发一次清理。异步任务单独按时间保留，未完成和待核查记录受保护。

首页“平台运行状态”分开统计等待和执行，展示最近派发、在途核查、清理状态和待核查数量。点击“待核查任务”进入独立列表，或在“调用记录”按完整 UUID、服务和状态查询。新调用不会挤掉待核查记录。确认 Ray 工作已结束且已核对外部影响后，打开记录并选择“确认已结束”。系统保留失败状态、确认人和时间，解除回收保护，不会再次运行脚本。

## 9. 常见问题

| 问题 | 如何处理 |
| --- | --- |
| 无法创建环境、Worker 类型为空 | 联系部署人员检查 Ray 连接和在线 Worker；不能在页面自行创建容器类型 |
| 依赖不兼容 | 对照项目 `requires-python` / `dependencies` 和环境解析版本，创建兼容的新环境 |
| `module` 配置错误 | 根目录 `main.py` 填 `module = "main"`；不要填文件路径或 `.py` 后缀 |
| 发布后仍是旧代码 | 检查目标分支、commit 是否推送，以及新 READY Revision 是否已激活 |
| 接口返回 404 / UNIMPLEMENTED | 服务是否启动、Endpoint 是否开放该协议、gRPC Stub 是否匹配当前 Proto |
| 401 / UNAUTHENTICATED | 检查 Bearer / metadata 和 Token 是否已删除；管理员登录不能替代 Token |
| HTTP 成功但业务没成功 | 检查 REST `status` 或 gRPC `execution.status`，以及 `error` 和调用记录 |
| 首次调用明显较慢 | 新环境或新 Worker 可能安装依赖、下载代码；正式接入前先做真实调用验证 |
| 管理端没有新日志 | 日志只随结果交付。同步查看响应，异步使用原 Token 获取结果 |
| Webhook 不更新 | 检查跟踪分支、仓库通知地址/事件，联系运维查看后台发布错误 |

排障时提供服务名、Endpoint、Request ID、Revision 和报错即可，不要发送密码或完整 Token。
