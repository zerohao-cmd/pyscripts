# 错误码与排查

先区分请求是否通过网关，再检查业务是否成功。异步请求还需要核对任务状态、结果是否存在以及读取协议。

## 本地和发布错误

| 现象 | 建议 |
| --- | --- |
| `ValueError` 或 `TypeError` 出现在导入时 | 检查装饰器参数、函数签名、类型注解和配置声明。 |
| `ConfigContextError` | 本地用 use_test_config，线上在执行期间读取值。 |
| `RemoteCallContextError` | 用 IO Hook 发起调用，本地跨服务还需提供路由适配器。 |
| 依赖不满足、模块找不到 | 核对 pyproject.toml、环境标签、锁定版本和 Git 根目录。 |

## 调用与任务

| HTTP | gRPC | 检查或处理 |
| --- | --- | --- |
| 200 且 FAILED | execution.status 表示失败 | 函数抛出异常或结果类型错误。读取 error 和可用的日志。 |
| 202 | FAILED_PRECONDITION | RESULT_NOT_READY，按重试提示稍后查询。 |
| 401 | UNAUTHENTICATED | 使用有效 API Token。 |
| 404 | NOT_FOUND | 核对公共入口、任务归属、原 Token、服务名和 ID。 |
| 409 | ALREADY_EXISTS | TASK_ID_CONFLICT，核对原协议、目标与请求内容。 |
| 409 | FAILED_PRECONDITION | NO_RESULT 或 RESULT_FORMAT_MISMATCH，查看 available_formats。 |
| 410 | FAILED_PRECONDITION | 结果过期或任务已删除，停止轮询。 |
| 422 | INVALID_ARGUMENT | 检查字段路径、参数类型、UUID、编码和范围。 |
| 413 或 429 | RESOURCE_EXHAUSTED | 控制单次请求大小和并发，检查准入状态。 |
| 503 | UNAVAILABLE | 检查调度、结果存储和服务状态，异步先查任务。 |
| 504 | DEADLINE_EXCEEDED | 核对客户端截止时间、接口时限与执行耗时。 |

任务可能从 ACCEPTED 进入 RUNNING，再到 SUCCEEDED、FAILED、TIMED_OUT 或 CANCELLED。OUTCOME_UNKNOWN 是故障原因，表示执行结果无法确认。RESULT_STORAGE_FAILED 表示写结果失败。两种情况都需要核对业务副作用，禁止自动重跑。

## 跨服务异常

用 `except ServiceCallError as exc` 捕获并检查 `exc.code`。调用方式见 [跨服务教程](/api-docs/hook/service-call)。

| code | 含义与处理 |
| --- | --- |
| `PERMISSION_DENIED` | 核对目标是否运行、是否通过 Service 导出，以及是否对当前调用方授权。 |
| `INVALID_ARGUMENT` | 核对传入的参数名称、位置和 Python 类型。 |
| `INVALID_RESULT` | 核对目标返回的值与声明。 |
| `VERSION_MISMATCH` | 本次请求已固定的版本无法调用该目标接口，核对发布变更。 |
| `CALL_CYCLE` | 调用链重复访问同一服务，拆除环路。 |
| `DEPTH_EXCEEDED` | 检查跨服务 8 跳和总深度 16 的上限。 |
| `CALL_LIMIT` | 每次根请求最多 1024 次跨服务调用，合并请求或分批处理。 |
| `OVERLOADED` | 目标容量已满，减少并发或增加可用资源。 |
| `TIMEOUT` | 检查目标时限与父调用剩余时间。 |
| `UNAVAILABLE` | 检查路由更新状态、Ray 连接与调度。 |
| `CHILD_FAILED` | 目标业务失败，提供根调用 ID 给目标服务负责人排查。 |
