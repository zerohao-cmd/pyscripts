# @hook 接口声明

用装饰器描述一个 Python 函数如何被调用。平台从函数签名推导参数结构、返回结构和执行方式。

## 参数速查

```python
from sc_hook import IOType, Int64, hook


@hook(
    io_types=[IOType.Rest, IOType.Grpc],
    endpoint_id="double",
    num_cpus=1,
    num_gpus=0,
    time_out=12.5,
)
def double_value(value: Int64) -> Int64:
    return 2 * value
```

| 参数 | 默认值 | 约束 |
| --- | --- | --- |
| `io_types` | 必填 | 非空的 IOType 列表，每种类型最多一次。 |
| `endpoint_id` | 函数名 | 同一代码版本内唯一。以英文字母或下划线起始，可含数字和连字符。 |
| `num_cpus` | None | 仅 Compute，指定时大于 0。 |
| `num_gpus` | None | 仅 Compute，指定时大于等于 0。 |
| `time_out` | None | 有限正数，单位秒，支持小数。省略时继承全局请求超时。 |

最后三个参数必须按名称传入。上例在 Python 中调用 `double_value(4)`，对外名称是 `double`，请求体为 `{"value":4}`。改 Python 函数名时，显式保留原接口 ID 可以保持调用路径稳定。

## 四种调用类型

| 类型 | 谁能调用 | 用途 |
| --- | --- | --- |
| `IOType.Rest` | 携带 API Token 的 HTTP 客户端 | JSON 请求 |
| `IOType.Grpc` | 携带 API Token 的 gRPC 客户端 | 强类型 RPC |
| `IOType.Inner` | 同服务内的 IO Hook | 内部拆分、计算 |
| `IOType.Service` | 目标服务已授权的其他服务 | 集群内跨服务调用 |

可以组合各类型。例如 `[IOType.Rest, IOType.Service]` 同时提供 HTTP 入口和受授权的服务间调用。仅标记 Inner 或 Service 的接口不会出现在公共 API 目录中。是否使用 `async def` 决定执行方式，和这里选择的协议相互独立。

## 函数签名检查

1. 至少声明一个有名称的固定参数，逐个标注类型，同时标注返回值。允许仅限关键字参数。
2. 避免保留名 `context`、仅限位置参数、`*args` 和 `**kwargs`。在模块顶层定义 Hook，保证注解所需名称在导入时可用。
3. 参数及返回值使用 [Hook 支持的类型](/api-docs/hook/data-types)。即使有 Python 默认值，REST 仍要求提交全部声明字段。gRPC 缺省标量使用 Protobuf 默认值。
4. `async def` 不接受 CPU/GPU 参数。要给计算分配资源，可以拆成单独的 `def`，从 IO Hook 中发起 [内部调用](/api-docs/hook/remote-call)。

本地导入可以发现大部分签名问题。跨模块 ID 重复、生成相同 RPC 名称等冲突还需要发布校验。
