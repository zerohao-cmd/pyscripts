# 同服务调用

把耗时计算拆成内部 Hook，让一个 IO 入口并发等待两个计算结果。这里以求平方和为例，输入 3 和 4，返回 25。

## 定义内部计算

[compute.py](../examples/internal-call/compute.py "python")

`IOType.Inner` 用于只在本服务使用的接口。发布时确保 `modules = ["main", "compute"]` 同时列出两个定义模块。平方计算很小，实际项目可以换成批处理或模型推理。

## 在 IO 入口等待结果

[main.py](../examples/internal-call/main.py "python")

```flow
sum_squares → 并发提交 square(3) 和 square(4) → 等待 9 和 16 → 返回 25
```

`remote_call` 是可等待调用。`asyncio.gather` 按传入顺序收集结果，Ray 是否能同时开始计算取决于可用资源。对于可变长度的数据，按批次提交或限制并发，避免一次创建海量任务。

## 直接调用与调度

| 调用方式 | 本地运行 | 平台上的 IO 入口 |
| --- | --- | --- |
| `square(3)` | 当前线程直接计算 | 直接调用装饰过的 Compute 会触发 RemoteCallContextError |
| `await square.remote_call(3)` | 当前线程同步执行计算 | Ray Task 执行，调用方异步等待 |
| `await helper.remote_call(...)`，helper 为 IO | 等待本地协程 | 当前 Actor 内的嵌套 IO 调用 |

发起方必须是正在执行的 IO Hook。普通协程、模块顶层和 Compute Hook 都不能独立发起 `remote_call`。直接调用普通 Python 辅助函数不会申请 Ray 资源，适合开销很小的转换。

## 错误与取消

本服务子调用沿用当前代码、环境和配置快照。参数绑定失败通常在调用方抛出 TypeError。子调用失败会向等待方传播异常，未处理时父调用也会失败。合计嵌套深度上限为 16。

父调用取消时平台尝试取消仍在等待的计算。已经完成的外部写入仍可能保留。`gather` 默认会传播第一个异常，其他分支可能继续运行。需要成组取消的工作可用 `asyncio.TaskGroup` 管理。

[下载同服务调用示例 · ZIP](/assets/examples/internal-call.zip)
