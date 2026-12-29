# 项目与发布

平台按 Git 修订读取项目描述，检查运行环境，再导入你指定的模块。先确定仓库根目录和模块名，能避免大多数首次发布错误。

## 单模块项目

最小项目包含根目录下的 `main.py` 和 `pyproject.toml`。可以把测试放在 `tests/test_main.py`，本地从仓库根目录运行 `python -m pytest -q tests`。

[pyproject.toml](../examples/hello-world/pyproject.toml "toml")

| 字段 | 填写方式 |
| --- | --- |
| `project.name` 与 `version` | Python 项目的名称与版本。公共 URL 使用控制台注册的服务名。 |
| `requires-python` | 与目标运行环境匹配。示例限定 Python 3.12 系列。 |
| `dependencies` | 声明业务代码需要的包和兼容版本。例如使用 Arrow 时增加 `pyarrow>=19`。 |
| `spec_version` | 当前 Hook 项目填写整数 2。 |
| `runtime` | 控制台中的逻辑环境标签，发布时解析到一个已激活的环境版本。 |
| `module` | 相对项目根目录的可导入模块名。例如 `main` 或 `app.handlers`，省略 .py 后缀。 |

## 拆分多个模块

在 [内部调用项目](/assets/examples/internal-call.zip) 中，`main.py` 负责组织工作，`compute.py` 负责计算。两个模块都定义了 Hook，因此都列入入口。

[pyproject.toml](../examples/internal-call/pyproject.toml "toml")

- `module` 和 `modules` 只能选择一个。普通包可以写成 `modules = ["app.api", "app.compute"]`，在 app 下保留 `__init__.py`。
- 发现器只登记由入口模块自身定义的 Hook。仅从另一个文件导入函数，无法让那个文件里的接口自动发布。
- 独立配置模块可以在入口顶层导入，也可以列入 `modules`。只在函数执行时才导入的配置类可能在发布时遗漏。
- 导入期间会执行模块顶层代码。把数据库连接、网络访问和配置字段读取放到调用期间。客户端脚本使用 `if __name__ == "__main__"` 保护入口。

## 选择运行环境

在「运行环境」确认 Python 版本、节点类型和锁定依赖。业务依赖由目标环境提供，项目里的版本约束用于校验。缺包或版本不匹配时，先创建并激活合适的环境版本，再发布业务代码。测试专用工具如 pytest 只需安装在开发环境。

平台提供执行用的 Hook SDK。项目可声明 SDK 约束用于本地开发和发布检查，避免把另一份 `sc_hook` 源码打进仓库。新项目建议使用 [兼容版本范围](/api-docs/reference/compatibility)。

## 发布与回滚

发布成功会生成不可变的代码制品、摘要和接口定义，并为 gRPC 生成契约。执行时绑定代码版本、环境版本和配置版本。后续切换环境标签时，应检查服务实际引用的版本，按需重新发布。

接口 ID、参数名和字段类型会影响客户端。修改前先评估兼容性，在发布历史核对新版本，按需重新生成客户端。回滚时同时确认旧环境仍可用，以及与该代码匹配的配置版本。
