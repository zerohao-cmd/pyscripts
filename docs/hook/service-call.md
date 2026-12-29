# 跨服务调用

让 `order-api.total` 调用单独发布的 `math-core.add`。入口使用业务 Token，后续调用在 Ray 集群内由 Router 按服务身份和接口授权。

```flow
客户端 → 网关 → order-api.total → Ray Router 鉴权 → math-core.add
```

[下载两个服务与测试 · ZIP](/assets/examples/service-call.zip)

## 发布目标服务

[main.py](../examples/service-call/math-core/main.py "python")

将 `math-core` 子目录作为独立 Git 仓库根目录，在平台以同名服务发布。目标可以是 Compute 或 IO。只声明 `IOType.Service` 时，`add` 仅向已授权服务导出。若要提供公共接口，额外声明对应的 Rest 或 Grpc。

## 发布调用方

[main.py](../examples/service-call/order-api/main.py "python")

再将 `order-api` 子目录单独发布为 `order-api`。`service("math-core")` 创建惰性代理，导入时不会访问集群。发起调用必须在正在执行的 IO Hook 中使用 await。接口名带连字符时使用 `await math["add-one"].remote_call(value=1)`。

目标按原始签名接收位置参数或关键字参数，并可应用目标函数的默认值。参数和返回值都要符合契约。日期、bytes 和 Arrow 表按 Python 对象传递。无需拼接网关地址、编码 JSON 或转发入口 Token。

## 验证授权和撤权

```bash
curl -fsS "$BASE_URL/v1/services/order-api/total" \
  -H "Authorization: Bearer $PYSCRIPTS_API_TOKEN" \
  -H 'Content-Type: application/json' \
  --data '{"a":1,"b":2}'
```

1. 首次未授权时运行上面的命令，预期业务失败。检查 `PERMISSION_DENIED`。目标停服或未导出也可能返回这个错误。
2. 在「服务 → math-core → 概览 → 跨服务调用」的 add 下勾选 order-api 并保存授权。重新发起一次请求，应看到 `SUCCEEDED` 和 `result: 3`。
3. 在「最近调用」展开跨服务明细，核对目标、耗时、状态、代码和配置版本。子调用仅保留元数据，子服务的详细异常和日志不会发给上游。
4. 取消勾选并保存。新请求再次被拒绝。已经开始的调用可能完成。删除重建同名服务后需要重新授权。

## 处理下游失败

在直接调用处捕获 `ServiceCallError`，按 `code` 决定业务行为。下面的写法在权限不足时给出可操作提示，保留其他错误，避免把错误当成有效的零金额。

```python
from sc_hook import IOType, Int64, ServiceCallError, hook, service

math = service("math-core")


@hook(io_types=[IOType.Rest])
async def checked_total(a: Int64, b: Int64) -> Int64:
    try:
        return await math.add.remote_call(a=a, b=b)
    except ServiceCallError as exc:
        if exc.code == "PERMISSION_DENIED":
            raise RuntimeError("请检查 math-core.add 授权及运行状态") from exc
        raise
```

每一跳独立授权。一次根调用首次匹配成功时固定下游的代码、环境和配置，后续同目标分支复用快照，仍会检查活动状态与授权。禁止循环调用。跨服务最多 8 跳，同服务与跨服务合计最多 16 层，每次根请求最多 1024 次跨服务调用。平台不会自动重试。进一步了解 [错误码](/api-docs/reference/errors) 和 [本地模拟路由](/api-docs/hook/testing)。
