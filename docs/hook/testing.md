# 本地测试与联调

先单独验证 Python 逻辑，然后在测试环境验证契约、版本和授权。示例都带有 pytest 用例，可以在本地运行，无需连接生产服务。

## 准备测试

解压任一项目，在它的 `pyproject.toml` 所在目录执行。跨服务包有两个根目录，应分别操作。`HOOK_INDEX` 指向组织的包源。

```bash
uv venv --python 3.12
source .venv/bin/activate
uv pip install --index "$HOOK_INDEX" -r pyproject.toml pytest
python -m pytest -q tests
```

`python -m pytest` 会从当前项目目录导入模块。遇到 `ModuleNotFoundError` 时，先确认当前目录和解释器。包源使用 HTTP 时，只在受控网络内为确认过的主机配置 uv 的可信主机选项。

## 验证 IO 与 Compute

[test_main.py](../examples/internal-call/tests/test_main.py "python")

直接调用 Compute 返回值，调用 IO 需要等待协程。测试中用 `asyncio.run` 启动事件循环。已运行事件循环的异步测试直接 await。最后一条断言验证了普通执行上下文不能独立发起 remote_call。

## 模拟跨服务路由

本地调用跨服务代理时需要绑定适配器。适配器要有 `remote_call`，并提供异步的 `call_service` 处理跨服务请求。测试应同时验证目标名称、接口、参数和失败路径。

[test_main.py](../examples/service-call/order-api/tests/test_main.py "python")

这里模拟授权结果。真实授权、契约和版本隔离还要通过 [两服务联调](/api-docs/hook/service-call) 检查。涉及配置时，用 [use_test_config](/api-docs/hook/config) 为每个类建立上下文，在退出后验证没有残留值。

## 上线前检查

1. 在测试环境发布并检查所有入口、协议、超时、代码和环境版本。核对只有预期的公共接口出现在目录中。
2. 用有效请求检查业务值，再删一个必填字段，验证 REST 422 中的字段路径。gRPC 则使用新生成的客户端检查响应字段和 `execution`。
3. 修改配置后分别检查旧请求和新请求，确认版本切换。测试跨服务调用时覆盖未授权、允许、撤权三个步骤。
4. 异步入口要验证同一 ID 重复提交、改参数冲突、断线续查与结果到期。检查调用日志截断标记，避免在测试数据中放真实客户信息。
