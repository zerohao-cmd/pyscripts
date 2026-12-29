# pyscripts Hook 接口定义规范

初次编写服务可按 [Hook SDK 教程](./docs/README.md) 操作。网关的 `/api-docs/hook/examples` 提供完整项目下载。

接口不再写在 `pyproject.toml` 中。业务函数通过轻量包
`pyscripts-hook` 的 `@hook` 装饰器声明，平台在发布阶段导入指定模块并生成
不可变 Endpoint Manifest、REST 路由和 Proto 契约。

Web UI 注册服务和修改仓库地址时，只接受 HTTP/HTTPS Git 地址，例如
`https://git.example.com/team/orders.git`。SSH、`git://`、`file://` 和本地路径
均不允许用于服务注册。

## `pyproject.toml`

`pyproject.toml` 只保留项目和发布级信息：

```toml
[project]
name = "order-pipeline"
version = "1.0.0"
requires-python = ">=3.12,<3.13"
dependencies = ["httpx>=0.28", "pyscripts-hook"]

[tool.pyscript]
spec_version = 2
runtime = "default"
module = "service"
```

多个接口模块使用：

```toml
[tool.pyscript]
spec_version = 2
runtime = "default"
modules = ["service.api", "service.jobs"]
```

`module` 和 `modules` 不能同时存在。模块必须可以在项目 ZIP 根目录下导入。
发布校验会在所选 Runtime Label 的临时 Ray Runtime Env 中导入这些模块，因此
业务依赖不需要安装在 API Server 中。
`pyscripts-hook` 由平台作为 Ray job-level module 提供，不要求 Runtime Label
重复安装；业务仓库仍可把它声明为开发/类型检查依赖。

旧的 `[[tool.pyscript.endpoints]]`、`para`、`return`、`task_type` 和
`entrypoint` TOML 格式不再接受。

## Endpoint

```python
from typing import TypedDict

from sc_hook import Int64, IOType, String, hook


class Item(TypedDict):
    sku: String
    quantity: Int64


@hook(io_types=[IOType.Inner], num_cpus=2)
def calculate_total(items: list[Item]) -> Int64:
    return sum(item["quantity"] for item in items)


@hook(io_types=[IOType.Rest, IOType.Grpc])
async def submit_order(customer: String, items: list[Item]) -> Int64:
    return await calculate_total.remote_call(items)
```

规则：

- `async def` 自动成为 IO endpoint；
- 普通 `def` 自动成为 Compute endpoint；
- 每个参数和返回值都必须有受支持的类型注解；
- endpoint ID 默认是函数名，可用 `endpoint_id="..."` 覆盖；
- `IOType.Rest` 和 `IOType.Grpc` 暴露公共接口；
- `IOType.Inner` 供同一服务当前 Revision 使用。
- `IOType.Service` 允许经过授权的其他服务调用。可以同时声明 Rest 或 Grpc 来公开该接口。
- `time_out` 是 `@hook` 的可选关键字参数，支持 IO 和 Compute。使用 `pyscripts-hook>=0.2.2`，例如 `@hook(io_types=[IOType.Rest], time_out=2.5)`。单位秒，要求有限正数。省略或传 `None` 时使用 CodeConfig 的 `PYSCRIPTS_INVOCATION_TIMEOUT_SECONDS`（默认 300 秒）。
- 接口超时随 Revision 发布，REST、gRPC 和平台内的 `remote_call` 共用声明。子调用的截止时间不能晚于父调用。普通 Python 直接调用不启动平台计时器。
- `num_cpus`、`num_gpus` 仅适用于 Compute endpoint；
- 同一 Revision 内的 endpoint ID 必须唯一。

## 类型

Hook 包提供与 Proto 对齐的显式类型：

```text
Float, Double, Int32, Int64, Uint32, Uint64,
Sint32, Sint64, Fixed32, Fixed64, Sfixed32, Sfixed64,
Bool, String, Bytes, Date, Datetime, DatetimeTz, ArrowTable, Int, Bigint
```

使用 `list[T]` 定义列表，使用 `TypedDict` 定义闭合结构。函数参数展平为
REST JSON 对象和 gRPC request message 字段；返回注解生成 response message。

### REST JSON 扩展类型

REST 按 Hook Schema 递归转换参数和返回值，适用于顶层参数、`TypedDict`
字段及 `list[T]` 元素。业务函数收到的对象与 gRPC 一致：

| Hook 类型 | REST JSON 格式（请求和返回通用） | Python 对象 |
| --- | --- | --- |
| `Bytes` | 标准 Base64 字符串，例如 `"AP8="` | `bytes`，示例为 `b"\x00\xff"` |
| `Date` | `{"year":2024,"month":2,"day":29}` | `datetime.date` |
| `Datetime` | Unix 毫秒整数，例如 `1720000000123` | 无时区的 `datetime.datetime` |
| `DatetimeTz` | `{"timestamp":1720000000123,"offset_minutes":480}` | 带固定 UTC 偏移的 `datetime.datetime` |
| `ArrowTable` | Arrow IPC **stream** 字节的标准 Base64 字符串 | `pyarrow.Table` |

日期和时间的 JSON 格式沿用 gRPC 字段语义，不接受 ISO 日期字符串。
`Datetime` 沿用执行进程本地时间语义，网关和 Worker 应配置相同的时区；
`DatetimeTz` 的偏移单位为分钟，范围为 `-1439` 至 `1439`，不保存时区名称。
两种时间类型都保留毫秒精度，返回值的不足一毫秒部分按向零方向截断。
函数返回 `Datetime` 时使用无时区对象，返回 `DatetimeTz` 时使用带时区对象。

Base64 使用标准字母表及所需的 `=` 填充，不接受空白字符。`Bytes` 的空值为
`""`；空表仍需编码为包含 Schema 的有效 IPC stream。Arrow 的字段类型、空值
和 Schema metadata 随 IPC 保留。网关依赖包含 `pyarrow`，业务 Runtime Env
也必须安装 `pyarrow`，并在业务项目的 `dependencies` 中声明该依赖。

客户端 Arrow 编码示例：

```python
import base64
import pyarrow as pa

table = pa.table({"value": [1, None, 3]})
sink = pa.BufferOutputStream()
with pa.ipc.new_stream(sink, table.schema) as writer:
    writer.write_table(table)
json_value = base64.b64encode(sink.getvalue().to_pybytes()).decode("ascii")

# 解码 REST 返回的 ArrowTable 字段
with pa.ipc.open_stream(pa.BufferReader(base64.b64decode(json_value))) as reader:
    restored_table = reader.read_all()
```

请求中的错误类型、非法日期、越界时间戳、无效 Base64/IPC 和多余字段会返回
HTTP 422，错误位置包含嵌套字段和列表索引。函数返回错误 Python 类型时，调用
记录为 `FAILED`，响应中的 `result` 为 `null`，执行日志保留。

## 本地执行与内部编排

直接调用保持普通 Python 语义：

```python
calculate_total(items)       # 同步本地调用
await submit_order(...)      # 异步本地调用
```

同一服务内，只有正在执行的 IO Hook 可以使用 `remote_call()`。

```python
result = await calculate_total.remote_call(items)
```

- 非 Ray 环境：Compute 直接同步阻塞执行，IO 被 `await`；
- Ray IO Actor：调用固定在当前 service/revision；
- Compute 目标作为通用 Ray Task 执行并等待 ObjectRef；
- IO 目标在当前异步 Actor 中作为嵌套异步调用执行；
- Compute endpoint 不能使用 `remote_call()`；
- 内部调用深度上限为 16；取消父调用会取消正在等待的 Compute ObjectRef；
- 子任务 stdout/stderr 会合并到父调用的日志结果中。

## 跨服务 remote_call

[完整示例](./USER_GUIDE.md#跨服务调用)使用 `service("math-core").add` 引用目标端点。调用者必须是正在运行的 IO Hook。调用时使用 `await`，支持位置参数、关键字参数和目标函数的默认值。平台按目标 Hook 的参数签名与返回类型校验原生值，Bytes、日期和 Arrow 表直接按 Python 类型传递。本地测试需要通过 `use_remote_call_backend` 绑定实现了 `call_service(name, endpoint, args, kwargs)` 的适配器。

Ray 调度器按服务 UUID 校验调用方与目标端点。每一跳单独授权，A 可以调用 B 并不赋予 A 调用 C 的权限。每次根请求内，第一次成功匹配下游参数时固定下游代码、运行环境和配置版本。同一服务的并发分支复用这一快照。停服、移除导出和撤权仍会阻止后续调用。删除服务后，同名新服务需要重新授权。

跨服务最多 8 跳，同服务与跨服务合计最多 16 层。每个根请求最多发起 1024 次跨服务调用。子调用共享根请求的剩余时间，取消根请求会尝试取消进行中的子调用。平台不会自动重试。网络中断或超时无法证明下游没有执行，有副作用的操作应传入业务幂等键。

在直接调用处捕获 `sc_hook.ServiceCallError`，读取 `.code` 处理错误。

| 错误码 | 含义 |
| --- | --- |
| `PERMISSION_DENIED` | 无授权、目标未导出或服务不可用 |
| `INVALID_ARGUMENT` / `INVALID_RESULT` | 参数或结果与目标契约不符 |
| `VERSION_MISMATCH` | 当前接口无法在已固定的版本中调用 |
| `CALL_CYCLE` / `DEPTH_EXCEEDED` / `CALL_LIMIT` | 调用链重复访问同一服务，或超出深度、次数限制 |
| `OVERLOADED` | 目标资源池已满 |
| `TIMEOUT` / `UNAVAILABLE` | 调用超时、路由快照过期或调度失败 |
| `CHILD_FAILED` | 目标 Hook 抛出异常，调用方不会收到目标异常详情或日志 |

管理端 `GET /admin/services/{service_id}/callers` 返回活动导出、候选调用方、已有授权、下游授权及版本。用 `PUT` 写入同一路径，传入 `{"expected_version":"上次读取的 version","grants":[{"caller_id":"调用方 UUID","endpoint_id":"add"}]}` 完整替换授权。空列表撤销全部，版本冲突返回 409。通过 `GET /admin/invocations/{invocation_id}/calls` 查询已回传的调用明细，按 `id` 与 `parent_id` 还原调用树。

## 服务级配置声明

使用 `from sc_hook import config`，对普通类加 `@config`，见 [SDK 示例](./pyscripts_hook/README.md#service-configuration)。多配置类项目可声明 `pyscripts-hook>=0.2.3,<0.3`。同一服务的多个模块级配置类共享一个配置版本，同名字段按模块和类隔离。仅接受原生 `str` 和 `int` 字段，生产环境必须显式填写所有字段。字段数、值长度和整数范围见 [配置限制](./CONFIG_PLAN.md#24-容量和版本)。

配置类位于独立模块时，在 Hook 模块顶层导入或使用 `modules = ["service", "settings"]`。仅在函数体中导入的模块不会自动被发布探测发现。可以在模块顶层创建配置实例，读取字段和创建依赖其值的客户端应放在调用期间。生产值不进入参数、公开 Proto 或环境变量。字段类型变化或新增会暂停自动激活，移除任意完整配置类需要管理员确认。重命名类或移动模块会触发移除确认，新类需重新填写生产值。

## 发布流程

1. 读取 `pyproject.toml` 中的 Runtime Label、模块列表和依赖约束；
2. 解析并验证 Runtime Label；
3. 将不可变 ZIP 发布到对象存储；
4. 在目标 Runtime Env 的临时 Ray Task 中导入 Hook 模块；
5. 校验 endpoint ID、函数类型、注解和资源设置；
6. 生成包含 Endpoint 和配置字段定义的 Manifest，排除配置默认值和生产值。
7. 为 gRPC endpoint 生成稳定字段编号的 Proto/Descriptor；
8. 生成 Revision、Artifact digest，在服务未停止且配置就绪时激活。

运行时只消费持久化 Manifest，不会在每次请求时重新发现接口。
