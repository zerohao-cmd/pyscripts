# Hook SDK 开发教程与完整项目

在网关打开 `/api-docs/hook` 可以阅读完整教程。按 Ctrl K 或 ⌘ K 搜索正文和代码。调用指南会使用当前已发布的公共接口，页面中的示例项目可以独立下载。初次使用建议先运行 [hello-world](./examples/hello-world/README.md)。

## 章节

| 主题 | 阅读顺序 |
| --- | --- |
| 创建服务 | [快速开始](hook/index.md) → [项目与发布](hook/project.md) → [装饰器参数](hook/decorator.md) → [数据类型](hook/data-types.md) |
| 执行与编排 | [IO 与 Compute](hook/execution.md) → [服务配置](hook/config.md) → [同服务调用](hook/remote-call.md) → [跨服务调用](hook/service-call.md) |
| 联调 | [资源与超时](hook/resources.md) → [本地测试](hook/testing.md) → [完整示例](hook/examples.md) → [常见问题](hook/faq.md) |
| 参考 | [错误码](reference/errors.md) · [SDK 版本兼容性](reference/compatibility.md) · [类型规范](../pyproject_interface.md#类型) |

## 完整项目

各目录下的 README 包含安装、测试和验证步骤。从 Git 浏览时可以直接打开下面的源文件。章节里以 `/api-docs/` 和 `/assets/` 开头的链接由 Web 网关提供。

| 目录 | 验证目标 |
| --- | --- |
| [hello-world](examples/hello-world/) | 同步加法请求返回 3 |
| [rest-grpc](examples/rest-grpc/) | 嵌套列表、TypedDict 与真实 gRPC 客户端 |
| [multi-config](examples/multi-config/) | 两组同名字段和测试上下文 |
| [internal-call](examples/internal-call/) | 两个模块协同计算平方和 |
| [service-call](examples/service-call/) | 两个独立服务的授权和撤权 |
| [etl-pipeline](examples/etl-pipeline/) | 订单清洗、配置快照和异步取结果 |
| [arrow-table](examples/arrow-table/) | Arrow IPC 编解码、空表与过滤 |

## 本地维护

从项目根目录执行以下命令。在浏览器打开开发服务器的 `/api-docs/hook`。阅读教程和下载 ZIP 可以独立使用，查看真实公共接口需运行本地网关。

```bash
cd ui
bun install --frozen-lockfile
bun run dev
```

编辑 Markdown 时，每章首行用一级标题，二级标题构成页内目录。单独一行的 `[main.py](../examples/hello-world/main.py "python")` 会在构建时嵌入对应文件，TOML 使用 `"toml"`。流程图使用 flow 代码块，节点用空格包围的箭头分隔。示例内容按 [构建脚本](../ui/scripts/tutorial.ts) 中的文件清单打包。增加章节时同时登记构建清单与 [网关入口](../src/pyscripts/api.py)。

验证时在 ui 下运行 `bun run test` 和 `bun run build`。从项目根目录运行 `uv run pytest tests/test_hook_tutorials.py tests/test_api.py::test_ui_is_served_when_distribution_exists`，使用项目测试设施和独立本地 Ray 集群检查发布、授权、协议和深链接。
