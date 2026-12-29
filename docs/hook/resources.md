# 资源与超时

用运行环境选择可调度的节点和依赖，用装饰器声明单次计算需要的资源和接口执行时限。

## 资源申请

```python
from sc_hook import IOType, Int64, hook


@hook(io_types=[IOType.Rest], num_cpus=2, num_gpus=0, time_out=45)
def count_positive(values: list[Int64]) -> Int64:
    return sum(value > 0 for value in values)
```

`num_cpus` 和 `num_gpus` 是 Ray 调度使用的逻辑资源。此例每次需要 2 个 CPU 配额，实际并行度由业务代码和底层库决定。平台默认 Compute 申请 1 个 CPU、0 个 GPU，管理员可以调整。

- CPU 必须大于 0。GPU 可以为 0。确实需要 GPU 时，指定 `num_gpus=1`，同时确认目标环境的节点类型、驱动和依赖。
- `async def` 使用平台管理的 Actor 资源。如果把 CPU/GPU 参数写在 IO Hook 上，模块导入就会失败。
- 任务长时间无法执行时，先在运行环境和服务运行情况中检查资源池、节点可用容量与待处理请求数。

## 接口执行时限

`time_out` 同时适用于 IO 和 Compute，单位秒。可填写 `0.5` 等有限正数，省略或填 None 时继承 CodeConfig 的 `PYSCRIPTS_INVOCATION_TIMEOUT_SECONDS`，代码默认值为 300 秒。0、负数、布尔值、NaN 和无穷大都会失败。

接口声明随代码版本发布。在「服务 → 概览 → Endpoint」和调用文档确认生效值和来源。直接在本地调用 Python 函数时不会启动平台计时器。

## 等待资源与执行

| 阶段 | 从哪里检查 | 应对方式 |
| --- | --- | --- |
| 客户端等待 | HTTP 超时、gRPC deadline、代理超时 | 为传输和调度留余量，需要断线查询时使用异步任务。 |
| 同步入口 | 网关调用调度器开始计时，包含等待和执行 | 超时通常表现为 HTTP 504 或 DEADLINE_EXCEEDED。 |
| 异步任务准入 | 等待 IO 容量或 Compute 配额 | 等待默认上限 30 秒，容量不足可能被拒绝或超时。 |
| 异步执行 | 获得准入后进入执行阶段 | 使用接口超时或全局超时。查任务状态及错误码。 |

异步注册要等待派发确认。请求很快返回并不意味着计算已经完成。计算资源不足时，即使延长 Hook 执行时限，准入仍可能失败。

## 子调用的剩余时间

子调用同时受自身超时和父调用剩余时间约束。父调用限时 30 秒，已用 24 秒，此时即使子接口设置 10 秒，也只剩大约 6 秒。并发分支不能为根请求延长截止时间。

遇到超时或取消时，先查原任务和目标系统的实际状态。网关无法保证外部操作已撤销。详见 [异常处理](/api-docs/reference/errors)。
