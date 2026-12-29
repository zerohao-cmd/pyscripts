# SDK 版本兼容性

顶部标记来自构建网关时的 Hook SDK 项目元数据。开发环境可以用下方命令检查本地安装版本。

```bash
python -c "from sc_hook import SDK_VERSION; print(SDK_VERSION)"
```

## 按能力选择版本

| 起始版本 | 能力 | 对应章节 |
| --- | --- | --- |
| 0.2.0 | Hook、同服务 remote_call、单配置类 | [内部调用](/api-docs/hook/remote-call) |
| 0.2.1 | service 代理、IOType.Service 和跨服务调用 | [跨服务调用](/api-docs/hook/service-call) |
| 0.2.2 | 接口级 time_out | [资源与超时](/api-docs/hook/resources) |
| 0.2.3 | 多个配置类共用一个配置版本 | [服务配置](/api-docs/hook/config) |

当前示例统一使用 Python 3.12，声明 `pyscripts-hook>=0.2.3,<0.3` 和 `spec_version = 2`。SDK 包要求 Python 3.12 或更高，业务代码还要满足平台可用运行环境的具体版本。

## 已发布服务与新发布

已发布版本根据保存的接口定义、能力与旧版约束判断兼容性。旧的单配置类无需拆分。若使用固定旧版本的依赖约束，新发布时可能拒绝当前平台 SDK。先核对控制台提示，在测试环境更新约束并验证，再发布。

新增跨服务导出、修改 time_out 或增加配置类都需要重新发布。仅调整已有配置字段的生产值，可以直接通过配置页面生成新配置版本。

## 调用端兼容性

SDK 供脚本作者定义接口。REST 客户端按 HTTP 契约调用，gRPC 客户端使用对应版本的 Proto。增加异步任务调用时，原同步调用方式仍可用。新版 REST 在路径中传入 task_id，旧版包装请求见 [异步兼容说明](/api-docs/rest/async#tasks)。

变更服务接口时，核对现有 JSON 字段、响应结构和 gRPC 契约版本。涉及不兼容的更改时，先用新接口 ID 并行发布，验证调用方迁移后再移除旧接口。
