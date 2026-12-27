# PyScripts 服务配置改造计划

> 当前工作区已经实现 SDK、管理端、存储和同步 REST / gRPC 执行路径。生产部署需按第 8.2 节升级。异步任务的注册及恢复仍在设计阶段，详见 [TASK_API_PLAN.md](TASK_API_PLAN.md)。

## 1. 用户可以做什么

开发者用 `@config` 声明服务需要的字段，在脚本中通过只读实例访问。平台同步代码时提取字段，管理员在「服务 → 配置」填写生产值。配置单独发布、热更新和回滚。已有调用全过程使用接收时的版本。

| 对象 | 负责的内容 | 何时变化 |
| --- | --- | --- |
| 业务仓库 | 字段名、类型、本地测试默认值 | 开发者提交代码 |
| Revision | 发布时发现的字段定义 `config_schema` | 创建新的代码版本 |
| Service | 已保存的生产配置版本和当前生效指针 | 管理员保存、回滚或激活代码 |
| 调用或任务 | 固定的 `revision_id`、`runtime_profile_version_id`、`config_version_id` | 仅在首次接收时写入 |

每个服务可以声明多个配置类，统一保存、激活和回滚。字段支持原生 `str` 和 `int`。未声明配置的服务沿用现有流程。暂不支持嵌套对象、容器、布尔、浮点、运行时写入、多个生产环境或密钥托管。配置用于普通业务参数，密码、令牌和私钥不应写入代码默认值或本配置表。

### 一个完整的发布示例

| 时间 | 管理员或平台的操作 | 线上行为 |
| --- | --- | --- |
| T1 | 订单服务 R102 使用配置 V3，任务 A 注册成功后排队 | A 固定 R102 和 V3 |
| T2 | Git 同步得到 R103，新增 `batch_size: int = 100` | R103 显示「等待配置」。R102 继续服务，生产表单中的新增字段为空 |
| T3 | 管理员补入 500，确认「保存并激活 R103」 | 同一事务切到 R103 和 V4。新任务 B 使用 500 |
| T4 | 管理员只把 500 改成 800，保存为 V5 | 后续任务读到 800。B 和它的内部调用仍读到 500，A 仍按 R102、V3 执行 |
| T5 | 管理员回滚到 V4 的内容 | 生成 V6，R103 不变。新任务读到 500，历史调用仍指向原版本 |

上表中的 V3、V4 是服务内展示编号。数据库关联始终使用不可变的 UUID，同一个编号在不同服务间没有关联。

## 2. SDK 设计

### 2.1 业务代码

在 `pyscripts-hook` 的 `sc_hook` 包导出 `config`。开发者只需一个装饰器，无需叠加 `@dataclass`，也无需向 Hook 形参中增加配置对象。

```python
# service.py
from sc_hook import IOType, Int64, String, config, hook


@config
class ServiceConfig:
    order_prefix: str = "TEST-"
    order_width: int = 6


settings = ServiceConfig()


@hook(io_types=[IOType.Rest, IOType.Grpc])
def format_order_id(order_id: Int64) -> String:
    return settings.order_prefix + str(order_id).zfill(settings.order_width)
```

可以在模块顶层创建 `settings`，也可从其他模块导入同一实例。读取字段要放在函数执行期间。禁止用 `PREFIX = settings.order_prefix` 在导入时固化配置，函数参数默认值、模块级客户端构造等同样会过早读取。平台发现接口和 Worker 加载模块时，提前读取必须报出模块名、字段名与修复提示。

### 2.2 测试默认值的边界

使用显式的测试上下文，便于在 pytest fixture 中统一启用。只有进入该上下文才允许使用源码默认值。这样即使生产注入意外缺失，脚本也不会连到测试系统。

```python
from sc_hook.testing import use_test_config
from service import ServiceConfig, format_order_id


with use_test_config(ServiceConfig):
    assert format_order_id(42) == "TEST-000042"

with use_test_config(ServiceConfig, order_prefix="QA-", order_width=4):
    assert format_order_id(42) == "QA-0042"
```

| 环境 | 可用值 | 缺值或误用时的处理 |
| --- | --- | --- |
| 显式本地测试 | 测试覆盖值优先，其次为源码默认值 | 无默认值又未覆盖的字段列为缺失。退出后恢复上一层上下文 |
| 普通 Python 进程，未进入测试作用域 | 无 | 读取时报 `ConfigContextError`，提示如何启用测试上下文 |
| 发布探测、Worker 模块导入 | 仅字段定义 | 允许创建实例，读取值立即报错 |
| 平台执行 Hook | 当前调用固定的完整生产值 | 缺失或类型错误时阻止执行，禁用测试覆盖入口 |

测试模式不通过 Ray 是否初始化、环境变量缺失或调用栈来猜测。测试默认值随原始业务代码存在于 Git 和代码包中，禁止把它们复制到平台的字段定义、管理接口或生产表单。

### 2.3 SDK 实现与校验

1. 在 `pyscripts_hook/sc_hook/_config.py` 增加装饰器、字段描述、只读访问、异常类型和内部上下文管理器。在 [包入口](pyscripts_hook/sc_hook/__init__.py) 导出公共装饰器，测试助手放在 `sc_hook.testing`。保留 SDK 无 Ray、数据库和 Web 框架依赖的特性。
2. 装饰器保留类名、模块名和类型注解，继续支持 IDE 补全。解析延迟注解，逐字段校验默认值。仅支持有注解的普通实例字段和可选的同类型常量默认值。拒绝空类、继承配置、私有字段、未注解的配置常量、动态工厂、嵌套配置和不支持的类型。校验错误指出类、字段和期望类型，省略具体值。
3. 使用描述符或等价的属性访问机制。先提取测试默认值，再替换类属性，避免漏读类属性上的默认常量。实例无参构造，不复制生产值。禁止通过构造参数、属性赋值或删除覆盖字段。类级访问、`repr` 和调试输出不得展开生产值。
4. 参考 [Hook 现有的调用上下文](pyscripts_hook/sc_hook/hook.py)，用 `ContextVar` 绑定配置声明身份、只读字段映射和执行作用域。将本地测试、平台发现、模块加载和生产执行明确区分，平台作用域内进入 `use_test_config` 应当报错。按声明身份检查访问，禁止一个类误读另一个类的值。所有上下文在 `finally` 中恢复，包括异常、超时和取消。执行结束后让作用域失效，防止脱离请求的异步子任务继续读取。
5. 生产所有字段必填。严格区分缺少键、`null`、`0` 和显式空字符串。整数拒绝 `True`、`1.0` 和字符串 `"1"`，字符串不自动转换或去空白。整数使用 JSON 数字，范围为 `-9007199254740991` 至 `9007199254740991`，避免浏览器保存时丢失精度。SDK、管理 API 和前端使用同一组边界测试。

### 2.4 容量和版本

| 限制 | 上限 |
| --- | --- |
| 单个 Revision | 每个模块级配置类至少 1 个字段，所有类合计最多 100 个字段 |
| 字段名 | 128 个字符，合法 Python 标识符，不以 `_` 开头 |
| 字符串 | 4096 个 Unicode 字符，保留空白，拒绝 NUL |
| 整数 | ±9007199254740991，严格区分布尔、浮点和字符串 |
| 完整值对象 | 64 KiB。按键排序，紧凑 JSON，非 ASCII 字符以 UTF-8 编码，键名和转义一并计入 |

发布探测还会按整数 `0`、空字符串 `""` 计算完整配置的最小 JSON 体积。若仅字段键和最小值就超过 64 KiB，拒绝发布并提示容量上限。实际值在保存时再次校验。

当前平台随 Ray Job 分发 `pyscripts-hook 0.2.3`。单类继续使用配置协议 1，多类使用协议 2 和 `multi_config` 能力。多配置类项目推荐 `pyscripts-hook>=0.2.3,<0.3`。发布探测读取实际导入 SDK 的版本与能力集，检查 `hook`、`remote_call` 和配置所需的 `config`。新发布严格校验 SDK 依赖，将 `sdk_version` 和 `required_capabilities` 写入 Manifest。已发布代码恢复历史发布或切换环境时，允许与 0.2.0、0.2.1、0.2.2 兼容的接口继续使用。老 Manifest 缺少 SDK 信息时，按原始依赖范围及接口所需能力判断。多类配置不能使用旧版兼容规则。Python 和其余依赖始终严格校验。发布历史会提示重新发布前需要调整的 SDK 约束。带配置的 Manifest 记录 `config_protocol`，缺失或不兼容时禁止激活和路由。

## 3. 平台发现与代码发布

### 3.1 从源码获取配置定义

沿用 [interface_metadata.py](src/pyscripts/interface_metadata.py) 中的模块导入和 Ray 探测流程。服务首次注册 Git 地址时尚无可解析的业务代码，配置页在首次同步或导入 Artifact 后展示字段。

1. 在已选 Runtime Env 中导入 `[tool.pyscript].module` 或 `modules`。在同一轮导入中同时收集 Hook 和 `@config` 声明，避免重复执行用户模块。使用仅在本次发现期间存在的收集器，过滤掉不属于当前 Artifact 的类。保留 Hook 仅发布显式模块内定义的函数这一规则。
2. 支持配置类放在 `settings.py`，只要声明的 Hook 模块在顶层导入它，或将该模块列入 `modules`。按源码相对模块名和类名去重，多个模块导入同一类只记录一次。不同模块允许同名类，同一模块重复定义同名配置类会拒绝发布。建议用 `[tool.pyscript]` 下的 `modules = ["service", "settings"]` 明确列出配置模块，尤其是业务函数采用延迟导入时。只在函数运行时才导入的配置无法预先发现，执行时拒绝读取未登记的类。
3. Worker 按服务 UUID、代码版本 UUID、制品 SHA-256 隔离加载任务、运行时缓存、解压目录和模块。IO、Compute 和内部调用都沿用这组标识，配置热更新无需重新加载代码。发现与运行阶段统一换算为源码相对模块名和类名，并按本次加载的模块命名空间隔离。不要把本地 Python 对象 ID 或临时解压路径持久化。测试连续发现多个同名模块、失败后再次发现及跨服务隔离。
4. 在 [schemas.py](src/pyscripts/schemas.py) 的 `RevisionInterfaceSpec`、`ResolvedRevisionRequest` 和二次校验中加入可选的配置定义。检查 [api.py](src/pyscripts/api.py) 中 Git 同步、Webhook、Artifact 导入、自动生成 gRPC 契约后的请求重建路径，确保字段不被丢弃。由 [create_revision](src/pyscripts/repository.py) 写入 Manifest。
5. 继续使用 `spec_version = 2`。旧 Manifest 缺少 `config_schema` 按无配置处理。对字段键和类型排序后计算 `config_schema_digest`，不混入测试默认值、生产值或服务 ID。单类沿用原字段键，多类的字段键包含模块与类名。业务 Proto、HTTP 参数和契约摘要不因配置变化而改变。

示例为 R102 的 Manifest 片段。字段名与类型用于版本兼容检查，声明位置用于运行时核验与开发者报错。

```json
{
  "config_class": "service:ServiceConfig",
  "config_schema": {
    "order_prefix": {"type": "str"},
    "order_width": {"type": "int"}
  }
}
```

多类 Manifest 使用 `config_protocol: 2`、空的 `config_class` 和完整字段键。例如两个模块都定义了 `Settings`，管理接口用以下格式返回和保存所有组的值。

```json
{
  "db:Settings.host": "db.internal",
  "cache:Settings.host": "cache.internal"
}
```

字段键格式为 `包.模块:类名.字段名`。表单、校验错误、缺失项、历史差异和快照使用相同的键。Web 表单和历史预览按模块与类分组，所有组共用一个提交按钮和一个 `config_version_id`。任意一组校验失败都会取消整次提交。本地测试可以组合 `with use_test_config(A), use_test_config(B):`。

### 3.2 兼容性与激活规则

每次以**目标 Revision 的完整字段集合**与当前生效的生产配置比较。所有版本只复用模块、类名、字段名和类型都相同的值。单类版本保留原有存储键，另从代码版本读取类名和模块名。管理端直接显示后端计算的差异，写入时由后端再校验一次。

| 代码变更 | 生产值处理 | 能否按现有策略自动激活 |
| --- | --- | --- |
| 首次声明 Config | 字段全部待填 | 否 |
| 定义相同，修改默认值、字段顺序或实现代码 | 复用原配置版本 | 是 |
| 新增字段 | 保留兼容值，新增字段必须填写 | 否 |
| 类型变化 | 清空该字段的候选值，不隐式转换 | 否 |
| 重命名 | 按删除旧字段、新增字段处理 | 否 |
| 仅删除部分字段，所有类仍存在 | 激活时生成只包含剩余字段的新版本，旧版本保留 | 是 |
| 移除任意完整配置类，包括改名、移动模块或漏导入 | 保留原绑定，检查模块后由管理员补齐缺项并确认移除 | 否 |
| 旧服务一直未声明配置 | 沿用原路径，执行快照中 ID 为空 | 是 |

表中“是”仍要求服务未停止、运行环境及契约等现有检查全部通过。删除后再添加的字段不自动找回更早的历史值。新增字段和类型变化即使提供了测试默认值，也会阻止自动激活。

### 3.3 修正激活流程

`persist_resolved_revision()` 在事务内锁定服务，创建 Revision 并派生 `config_status`。待处理版本以 READY 提交，管理员可以随后激活。

| `config_status` | 判定条件 | 允许的操作 |
| --- | --- | --- |
| `REMOVAL_PENDING` | 至少一个原有配置类未被发现 | 管理员补齐缺项并确认移除后激活 |
| `NOT_REQUIRED` | 线上与目标均无配置 | 直接按原发布规则处理 |
| `COMPLETE` | 现有生产值已覆盖目标所需字段，且类型匹配 | 可按原规则激活，切换时只保留目标字段 |
| `PENDING` | 还有未设置或类型不匹配的字段 | 禁止直接激活，可以提交完整配置并激活 |

```mermaid
flowchart TD
    A[同步 Git 或导入代码包] --> B[发现并校验 Hook 和 Config]
    B --> C[创建 READY Revision]
    C --> D{配置是否完整}
    D -->|缺少原有配置类| L[保留旧配置并等待确认]
    L -->|管理员补齐缺项并确认移除| K
    D -->|缺少或类型变化| E[提交 READY 并标记等待配置]
    E --> F[管理员补齐字段并确认激活]
    D -->|完整或无需配置| G{服务已停止}
    G -->|否| H[按原策略自动激活]
    G -->|是| I[保留 READY 等待手动激活]
    I --> J[管理员确认激活]
    J --> K[事务内校验并切换代码与配置]
    H --> K
    F --> K
```

- **自动发布**发现合法声明但生产值不足时，提交 `READY + PENDING`，返回缺失和变更字段。首次发布保持 `REGISTERED`，更新时旧版本及其配置继续服务。非法声明仍按构建失败处理。重复同步相同 Git commit 时重新计算待配置状态，无需重建 Artifact。
- **手动激活**和自动激活共用同一套校验。现有激活 API 在配置不全时返回 `409 CONFIG_NOT_READY`。管理员可在配置页一次性提交完整值并激活选中的 READY 版本。不能先把候选配置写到当前线上版本。
- **停止和启动**保持原语义。停止期间更新配置或激活新代码均不启动服务。启动前再次检查已选 Revision、配置和现有契约，失败时继续停止。
- **仅更新配置**时不重新同步 Git、不构建 Artifact、不重建运行环境、不重启 Actor。配置回滚只改变配置绑定。代码切换仍遵循现有可激活状态和路由冲突检查。

## 4. 数据模型、并发更新与回滚

### 4.1 配置版本、发布记录和执行引用

在 [models.py](src/pyscripts/models.py) 新增 `ServiceConfigVersion`，表名 `service_config_versions`。每一行保存一份完整、不可变的生产配置。按服务保留历史版本，暂不提供单独删除历史版本的操作。

| 字段 | 类型与约束 | 用途 |
| --- | --- | --- |
| `id` | UUID 主键 | 运行时和管理接口使用的版本 ID |
| `service_id` | UUID，引用服务 | 版本归属，所有读取都带服务条件 |
| `version` | 正整数，服务内唯一 | 展示为 V1、V2 等，按创建顺序递增 |
| `revision_id` | UUID，引用创建时的同服务 Revision | 追踪当时的定义来源，兼容的其他 Revision 也可复用该配置 |
| `config_schema_digest` | 字符串 | 校验字段集合与类型，按原 Revision 可复算 |
| `values` | PostgreSQL JSONB，测试用现有 `JSON_VALUE` | 所有生产字段的完整值，无多余字段 |
| `source`、`restored_from_id` | 操作类型、可空 UUID | 区分人工保存、字段删除后自动生成、回滚及其来源版本 |
| `created_by`、`created_at` | 操作主体、带时区时间 | 管理员身份来自 `request.state.admin`，自动操作使用系统身份 |

- `services.active_config_version_id` 指向生效版本。服务尚未有活动代码或当前代码未声明配置时为 `NULL`。服务停止后保留已选绑定。对指针做同服务约束，禁止跨服务关联。
- `invocation_executions.config_version_id` 是带索引的可空 UUID 外键，引用 `service_config_versions.id`，`ON DELETE RESTRICT`。无 Config 或历史无配置记录为 `NULL`。同步调用、异步任务共用这一列，不另建第二份任务配置。
- 使用 [db.py](src/pyscripts/db.py) 和 `pyscripts-db --init` 做可重复执行的增量升级。先建版本表，再添加可空引用、约束和索引。处理服务表与配置表的相互引用，PostgreSQL 可在表创建后添加命名约束。旧表升级不能只调用 `create_all`。既有无配置 Manifest 和调用记录不做推测性回填。

### 4.2 一次保存的事务边界

1. 管理员打开页面时取得目标 Revision、当前活动 Revision 和当前配置版本 ID。提交完整字段集合，并回传打开页面时看到的两个活动 ID，首次发布显式传 `null`。
2. 在短事务中锁定服务行，重新读取目标 Revision、活动绑定、服务状态和目标 Schema。比较预期 ID，任一不符均返回冲突，避免覆盖其他管理员的修改或在 Git 更新后误切版本。确认目标属于当前服务，状态允许对应操作。
3. 严格校验所有值，拒绝缺少键、多余键、重复键、空值 `null` 和类型错误。版本号在持有服务行锁时分配，用唯一约束 `(service_id, version)` 兜底。普通保存若字段定义与值都未改变，复用原版本，仍按请求决定是否激活新代码。
4. 新版本落库、切换活动指针、必要时调用 `activate_revision()`、写入审计和 Outbox 事件在同一事务中完成。任一步出错，代码和配置一起回滚。事件只携带服务、Revision、配置版本 ID 和操作类型。事务提交后刷新相关路由和管理页面。若提交后的刷新失败，记录告警并重试刷新，不再次创建版本。
5. 回滚时读取同服务历史版本，检查与当前活动 Schema 及配置类的模块名、类名完全匹配。单类历史记录按来源代码版本识别所属类。确认后复制其值生成新版本，记录 `restored_from_id`，保持代码版本不变。不兼容时返回字段差异，可由管理员在当前表单中复用仍兼容的值，重新确认后保存。
6. 配置更新与新调用登记在同一服务行上协调。登记可使用共享锁，配置变更、发布和停服使用排他更新锁。读取运行环境绑定时还要与环境切换流程协调，按一致顺序锁定相关行后重新取值。提交调用快照再释放锁，执行脚本期间不持锁。

### 4.3 整次发布恢复

`service_releases` 按服务分配独立的发布序号，保存不可变的 `revision_id`、`runtime_profile_version_id`、环境引用、`config_version_id`、来源、操作者和时间。首次升级只为已有活动绑定建立一次基线，包括已停止的服务。旧调用继续保留空配置 ID。激活代码、实际变更配置和跟随 Runtime Label 切换环境时，在同一事务追加一条记录，并写入 `service.released` 事件。相同绑定的普通保存不增加记录。

| 操作 | 代码 | 运行环境 | 配置 |
| --- | --- | --- | --- |
| 回滚配置 | 保持当前 | 保持当前 | 校验完整定义，复制历史值产生新 V 号 |
| 恢复发布 | 切换到当时的 Revision | 校验当时的环境，若已变化则固定到原版本 | 复用当时的版本 ID，可为空。记录新发布号和来源发布 ID |

恢复发布前下载并核对 Artifact 摘要，事务内复查服务归属、预期活动绑定、目标状态、SDK 协议、环境依赖、配置定义、契约及 gRPC 路由。仅此入口允许恢复已有发布记录的 DRAINING 版本。不会切换其他服务共用的环境标签。环境已退休、制品已清理、契约不可用或路由被占用时拒绝恢复，服务保持原状。发布记录保留引用，无法保证外部制品或已退休环境仍可用。恢复发布会按目标代码和历史快照整体切换。涉及移除任何当前配置类时仍需显式确认。停止中的服务保持停止。

## 5. 管理 API

所有路径相对 `/admin/services/{service_id}`，使用现有管理员会话。普通业务 Token 无权读写生产配置。仅在配置专用管理接口中返回生产值，响应设置 `Cache-Control: no-store`。

| 方法与相对路径 | 请求 | 结果 |
| --- | --- | --- |
| `GET /config?revision_id={id}` | 指定目标 Revision，可省略 | 表单字段、变更类型、可复用值、活动绑定、缺失项及目标状态 |
| `POST /config/versions` | 目标、保存模式、预期活动绑定和完整值 | 保存当前配置，或保存并原子激活指定代码版本 |
| `GET /config/versions` | 分页游标及数量 | 版本号、来源、创建人、时间、是否生效，不含值 |
| `GET /config/versions/{version_id}` | 指定同服务版本 | 历史定义和值，返回与当前目标的兼容信息供回滚预览 |
| `POST /config/versions/{version_id}/restore` | 预期活动 Revision 和配置 ID | 生成回滚版本并返回生效绑定 |
| `GET /releases` | 按发布序号倒序查询 | 代码、环境、配置三项绑定及审计信息 |
| `POST /releases/{release_id}/restore` | 预期活动绑定及必填的 `expected_release_id` | 恢复整次发布并返回新的绑定 |

两种历史列表均支持 `before`（不含该序号）和 `limit`（默认 30，最多 100）。表单的 `release_id` 用于提交 `expected_release_id`，检测仅环境变化以及回滚后绑定再次相同的情况。Web 对每次写入都携带该字段。表单和发布记录的 `removed_classes` 列出将移除的完整配置类名。只要列表非空，保存并激活或恢复发布时都必须传入 `confirm_removal: true`。保存并激活需要提交目标代码的完整值，移除所有配置时提交 `values: {}`。常规激活接口不能跳过确认。

未指定目标时优先选活动 Revision，没有活动版本时选最新 READY。若尚未同步代码则返回空状态。发布历史里的「去配置」总是明确指定 Revision，避免同时存在多个待配置版本时选错。

### 5.1 表单与提交示例

管理员正在查看候选 R103。当前线上是 R102 和 V3。字段 `batch_size` 不出现在 `initial_values` 中，页面按缺失处理。

```json
{
  "target_revision_id": "00000000-0000-4000-8000-000000000103",
  "revision": "R103",
  "revision_status": "READY",
  "active_revision_id": "00000000-0000-4000-8000-000000000102",
  "active_config_version_id": "10000000-0000-4000-8000-000000000003",
  "active_config_version": 3,
  "config_status": "PENDING",
  "fields": [
    {"name": "order_prefix", "type": "str", "change": "UNCHANGED"},
    {"name": "order_width", "type": "int", "change": "UNCHANGED"},
    {"name": "batch_size", "type": "int", "change": "ADDED"}
  ],
  "initial_values": {"order_prefix": "ORD-", "order_width": 8},
  "missing_fields": ["batch_size"],
  "removed_fields": []
}
```

管理员确认后向 `POST /config/versions` 发送以下请求。`APPLY` 仅允许修改当前已选 Revision 的配置，`ACTIVATE_REVISION` 仅允许选定可激活的 READY 版本。服务处于 STOPPED 时两种操作均维持停止。

```json
{
  "mode": "ACTIVATE_REVISION",
  "target_revision_id": "00000000-0000-4000-8000-000000000103",
  "expected_active_revision_id": "00000000-0000-4000-8000-000000000102",
  "expected_active_config_version_id": "10000000-0000-4000-8000-000000000003",
  "values": {"order_prefix": "ORD-", "order_width": 8, "batch_size": 500}
}
```

新版本返回 `201`，完全相同的普通保存返回 `200`。返回新的活动 Revision、配置版本 UUID、展示编号和服务状态。若保存后连接中断，重新获取服务器绑定并比对，避免直接重复创建回滚版本。

### 5.2 错误与既有接口

| HTTP | 错误码或条件 | 管理端处理 |
| --- | --- | --- |
| 401 | 会话失效 | 使用现有登录流程，清除已加载的值 |
| 404 | 服务、目标 Revision 或配置版本不存在或归属不同 | 不返回其他服务信息 |
| 409 | `CONFIG_NOT_READY` | 列出待填字段，转到对应 Revision |
| 409 | `CONFIG_REMOVAL_PENDING` | 检查是否遗漏配置模块，逐项核对将移除的类 |
| 409 | `RELEASE_UNAVAILABLE` | 核对原始制品和存储可用性 |
| 409 | `CONFIG_CONFLICT` | 显示版本已变化，要求重新加载比较，不自动覆盖 |
| 409 | `CONFIG_SCHEMA_MISMATCH` | 列出不兼容字段，阻止直接回滚 |
| 422 | `INVALID_CONFIG` | 返回字段路径、错误码和期望类型，聚焦首个错误 |

扩展 `ServiceResponse`、`RevisionResponse`、`RevisionDetailResponse` 及 `InvocationListItemResponse`。服务展示活动配置 ID 和编号，Revision 展示 `config_status`、待填数量及能否激活，管理员调用详情展示当时的 `config_version_id` 和编号。列表批量查询，避免逐行查询和传输字段值。补充结构化错误体 `detail.code` 与 `detail.fields`，过滤框架校验错误中的原始输入。

## 6. 执行时如何固定配置

### 6.1 同步请求与异步任务

| 入口 | 固定时间 | 实现位置 |
| --- | --- | --- |
| 同步 REST | 解析活动 Endpoint 后，在创建调用的事务中固定 | [api.py](src/pyscripts/api.py) 和 `begin_invocation()` |
| 同步 gRPC | 保留已匹配路由的 Revision，在调用登记时绑定兼容的配置 | [grpc_gateway/server.py](src/pyscripts/grpc_gateway/server.py) 与 [registry.py](src/pyscripts/grpc_gateway/registry.py) |
| 异步 REST 和 gRPC | 首次成功注册时，与 `ACCEPTED` 一起提交 | [任务计划第 3.4 节](TASK_API_PLAN.md#34-执行快照的配置绑定) 中的共享登记流程 |
| 同服务 `remote_call()` | 继承父调用 | [runtime/actor.py](src/pyscripts/runtime/actor.py) 的 `ActorRemoteCallBackend` |
| 跨服务 `service(...).endpoint.remote_call()` | 首次调用固定目标服务自己的代码、环境与配置，按根请求复用 | [runtime/router.py](src/pyscripts/runtime/router.py) 的 `ServiceRouter` |

平台统一解析并核验 `service_id`、`revision_id`、`runtime_profile_version_id`、`config_version_id`、环境与 Artifact 摘要。配置版本必须属于本服务并满足已选 Revision 的字段定义。无配置时明确绑定空上下文。发现活动配置无效时禁止新的执行，返回 `CONFIG_NOT_READY`，REST 使用 409，gRPC 使用 FAILED_PRECONDITION。

同步 gRPC 的路由快照只携带固定目标和配置版本引用，不含生产值。同一 Revision 热更新配置后，登记时在事务里读取最新指针，避免等待路由表下次定时刷新。如果已经匹配的旧 RPC 在登记前发生代码切换，保留匹配时属于旧 Revision 的版本引用，禁止用新代码的配置拼接旧路由。新任务注册仍要在数据库核实活动目标。路由刷新、重启和旧请求排空均要覆盖测试。

异步任务的配置来自首次登记记录。重放同一 ID 时不重新选择配置，配置内容和版本号不参与请求摘要。Dispatcher 恢复任务时按所存 ID 读取。暂时不可读就重试读取原版本，确认丢失、损坏或归属不符时记 `FAILED / CONFIG_SNAPSHOT_INVALID`，告警并阻止脚本执行。查询状态和结果不需要加载配置。

### 6.2 Ray 与 SDK 的分工

1. 控制面按版本 ID 一次读取配置，验证后构造内部 `ConfigSnapshot`，包含配置版本 ID、协议、声明身份及不可变字段元组。服务和代码标识由派发目标携带。控制面按服务 ID、配置版本 ID、定义摘要缓存已校验的字段元组，每进程最多 256 条，按 LRU 淘汰。只有缓存未命中才加载值，不缓存活动指针、缺失结果或错误。持久化的执行快照只保存版本引用，Ray 派发时按值传输。Worker 无需数据库连接，字段访问不发网络请求。
2. [调度器](src/pyscripts/runtime/directory.py) 的 `execute`、`execute_grpc` 和 `_execute_compute` 统一传入独立的内部配置参数。覆盖 IO Actor 及 [Compute Task](src/pyscripts/runtime/compute.py) 的两种传输方式。配置不合并进业务参数、公开 context、环境变量、Runtime Env 或全局 Actor 属性。
3. [VersionedRuntime](src/pyscripts/runtime/loader.py) 在模块加载完成后、调用业务函数前绑定 SDK 上下文。生产值在 Worker 中转成只读映射。REST 与 gRPC 使用相同的作用域管理器，退出时恢复前一个上下文。模块缓存键和 Actor 池无需加入配置版本号。
4. `ActorRemoteCallBackend.remote_call()` 和 `_with_context()` 持有父调用的固定快照。嵌套 IO 复用，IO 转 Compute 时将同一快照显式传入远端。不能假设 Python 的 `ContextVar` 自动跨 Ray 进程传播。禁止把运行时配置写进已加载的模块对象。
5. 服务配置变更后，已登记任务、排队任务、执行中调用及其子调用继续使用原值。旧版本由外键及在途保护保留。删除服务前检查在途、待核查任务和旧路由引用，先清理相关执行引用、解除活动指针，再清理配置版本和 Revision。任务去重标记不含配置内容。

### 6.3 数据可见性

平台不得自动把字段名或配置值添加到 `/v1/catalog`、公开 API 文档、Proto、任务结果或调用日志。记录操作时只输出版本 ID、操作主体、时间及变更字段名。防止框架异常、SQL 参数调试和调度参数打印泄露内容。业务代码自身仍能打印或返回读取到的值，管理界面应明确提醒用户勿填写敏感数据。

## 7. Web 管理端

### 7.1 入口与页面

在 [App.tsx](ui/src/App.tsx) 现有服务详情中增加「配置」标签页，把编辑器独立为 `ui/src/ServiceConfigPanel.tsx`。保留原「设置」弹窗管理 Git、Webhook 和日志保留策略。未打开配置页时只加载状态与版本摘要。

页面示例对应第 1 节的 T2。正在编辑的目标和线上版本应同时可见，避免误以为候选值已经生效。

```text
订单服务       线上 R102 · 配置 V3 · 运行中
[概览]  [配置 · 1 项待填]

目标代码  [R103 · 等待配置 ▾]                  [配置历史]
本次激活将同时切换代码和配置，已接收的任务保持原版本。

字段                 类型      生产值            与线上比较
order_prefix         str       [ORD-       ]     沿用
order_width          int       [8          ]     沿用
batch_size           int       [           ]     新增 · 必填

请勿填写密码和令牌。还需设置 1 个字段。
                                [放弃修改]  [保存并激活 R103]
```

| 场景 | 页面行为 |
| --- | --- |
| 尚无 Revision | 显示「同步代码后发现配置字段」和「同步并发布」入口 |
| 目标未声明配置 | 显示无需配置，隐藏保存操作，历史仍可查 |
| 正在编辑活动版本 | 显示当前配置和未保存差异，主操作为「保存并生效」，确认提示只影响新调用 |
| 正在编辑 READY 版本 | 展示候选字段和已删除清单，主操作为「保存并激活该版本」，确认时列出代码及配置变更 |
| 已停止 | 明确显示「保存后服务仍停止」，激活后可另行点击启动 |
| 历史版本 | 按版本倒序展示，按需查看详情和差异。回滚前提示目标、影响范围和将创建的新版本 |
| 只读代码版本 | DRAINING、RETIRED 等状态不提供越过原激活规则的操作 |

### 7.2 表单和交互

1. [types.ts](ui/src/types.ts) 定义 `ConfigField`、`ConfigForm`、`ConfigVersion`、`ConfigStatus` 和写入请求类型。字段变化包括 `UNCHANGED`、`ADDED`、`TYPE_CHANGED`，已删除字段单独列出，不随表单提交。
2. [api.ts](ui/src/api.ts) 封装第 5 节的读取、保存、版本详情及恢复方法。扩展现有 `ApiError` 保留结构化字段错误和冲突码，同时兼容旧的字符串错误。401 继续走统一会话处理。
3. 用 SolidJS 管理受控输入。保留原始文本和「已设置」标记，只有管理员明确选择空字符串时才提交 `""`。整数输入先校验十进制文本和范围，再转换成安全整数，防止空白转成 0、超长整数被舍入或小数被截断。新增及类型变化的字段不显示测试默认值。保留 0、负整数和字符串内部空白。
4. 必填未完成、字段无效或正在提交时禁用保存，并在行内标明原因。确认对话框显示服务、目标代码、当前配置编号及变更字段。只在内存中保存草稿，离开页面、切换服务或目标前提示未保存修改。退出登录立即丢弃草稿。慢请求返回时核对服务和目标，防止旧表单覆盖当前选择。
5. 收到 409 时保留本地草稿供对照，提示刷新并重新确认。若类型改变，禁止直接套用旧草稿。成功后同步刷新服务摘要、发布历史、配置版本和相关契约。轮询或全局刷新不得无提示重置编辑中的表单。
6. 版本历史列表按需展开，显示时间、创建人、来源及与当前版本的差异。仅字段及其所属配置类都匹配的版本可直接回滚。无配置、加载、错误、无权限和网络重试均有明确界面反馈，状态不只依赖颜色。

### 7.3 联动现有操作

- `PublishRevisionModal` 将实际返回的 Revision 交给 `onPublished`，根据 `status`、`config_status` 和服务状态展示「已激活」「已构建，等待配置」或「已构建，服务仍停止」。出现等待配置时提供「去配置 R103」入口。
- 发布历史的 READY 行显示配置状态。缺失时将「激活」换成「去配置」，直接定位该行的 Revision。启动、激活返回配置错误时也能跳转。服务侧栏显示待填提示，避免 Webhook 自动同步后无人察觉。
- 管理员调用详情在现有 Revision、运行环境信息旁增加配置版本号和可复制的 ID。无配置显示「未使用配置」。删除服务确认框说明会同时删除配置历史。公开 [ApiDocs.tsx](ui/src/ApiDocs.tsx) 不增加生产配置入口。

## 8. 分阶段实施

Config 功能已接入现有同步调用路径。后续异步任务开发直接复用同一套配置绑定代码及迁移。两份计划中的 `invocation_executions.config_version_id` 只建一次。

| 阶段 | 主要改动 | 完成标准 |
| --- | --- | --- |
| 1 · SDK | 新增 `sc_hook/_config.py`、`sc_hook/testing.py`，更新包入口、SDK 版本及 [SDK 文档](pyscripts_hook/README.md) | 实例可直接引用，显式测试默认值和只读上下文隔离通过 |
| 2 · 平台发现与存储 | `interface_metadata.py`、`schemas.py`、`models.py`、`db.py`，新增 `service_config.py` 统一校验、比较和解析 | 存量数据库可升级，空库可创建，能识别并持久化声明，旧服务不受影响 |
| 3 · 执行链路 | `repository.py`、REST、gRPC 网关、`runtime/` 和任务 Dispatcher | 同步调用和已接入的异步任务均固定配置。IO、Compute、嵌套调用及恢复读取正确 |
| 4 · 发布与管理 | `api.py`、`repository.py`、管理请求及响应模型 | 配置不全可保存 READY，管理员可一次切换目标代码及配置，保存冲突和回滚可验证 |
| 5 · Web | 配置页、服务详情、发布弹窗、历史记录、调用详情和 [样式](ui/src/styles.css) | 从首次同步到填写、激活、热更新、回滚均可在 UI 完成 |
| 6 · 集成与上线 | 更新 [用户指南](USER_GUIDE.md)、[接口规范](pyproject_interface.md)、[项目说明](README.md) 及部署检查 | 全链路验收通过，旧服务和旧客户端可继续使用，完成升级与回退演练 |

### 8.1 验收矩阵

| 范围 | 测试与预期 |
| --- | --- |
| SDK | 新增 `pyscripts_hook/tests/test_config_decorator.py`。覆盖延迟注解、非法类、布尔伪装整数、边界值、默认值覆盖、嵌套测试及退出恢复。未进入测试或执行上下文时不得读到测试值 |
| 发现与发布 | 扩展 `tests/test_interface_metadata.py`、`test_api.py`。覆盖独立模块、重复导入、多类同名字段及重复声明、导入期误读、无 Config、Git、Webhook、导入包和同一 commit 再同步 |
| 数据与权限 | 扩展 `test_repository.py`、`test_auth.py`。旧库重复升级、跨服务 ID、管理员身份、业务 Token 拒绝、过期表单并发保存、事务失败回滚、历史引用保护 |
| 配置演进 | 首次待填、仅改默认值、字段新增、删除、改名、类型变化、配置类意外消失、单类同名字段跨类回滚、停止后激活和启动。旧线上值不能被候选表单改变 |
| 运行时 | 扩展 `test_runtime_loader.py`、`test_scheduler.py`、`test_actor_integration.py`、`test_compute_task.py`、`test_grpc_gateway.py`。REST / gRPC × IO / Compute 均覆盖，并验证同 Actor 并发、旧路由、异常和取消后无串值 |
| 异步任务 | 按第 1 节运行 T1 至 T5，A 在补交、重启后重领及跨 Worker 子调用均用 V3，B 始终用 V4。模拟配置引用失效，Hook 调用次数必须为 0 |
| 信息边界 | 使用唯一测试标记，检查公开目录、原始 Proto 包、任务请求摘要、错误信息、日志、普通管理列表和浏览器持久存储均没有平台自动附加的值 |
| Web | 新增 `ui/tests/serviceConfig.test.ts`。覆盖字段比较、未填与显式空值、整数解析、切换目标、冲突刷新和按钮状态。浏览器验证首次注册无活动代码、已有服务补配、历史回滚和停止服务流程 |

建议分别执行 `uv run pytest pyscripts_hook/tests` 和 `uv run pytest tests`。在 `ui/` 下执行 `bun test`、`bun run typecheck` 和 `bun run build`。并发和锁使用独立 PostgreSQL 实例验证，跨进程隔离与热更新使用真实 Ray 环境验证。

### 8.2 上线与回退

从单配置版本升级到多配置版本不需要更改数据库表或重写历史配置。回退到只支持协议 1 的网关前，需先恢复单类或无配置的发布版本，并等待多类版本的在途调用完成。无需新增 Pod、端口、Redis 或每个服务的环境变量。网关镜像包含新版 Web、控制面和 Ray Job 分发的 Python 模块。业务生产值进入数据库，平台连接参数由 CodeConfig 提供。备份范围增加两张历史表，备份和管理接口按生产数据保护。开发环境更新本地 SDK，生产环境无需向每个 Runtime Label 单独安装 SDK。

**升级窗口**。当前网关为单副本 Recreate，升级会有短时不可用。现有 90 秒终止宽限期短于默认 300 秒调用上限，升级前应停止新流量并等待在途请求完成，或按实际最长调用调整宽限期。单次配置保存无需重复部署。Actor 命名协议已升至 V14，旧 Actor 排空期间可能暂时同时占用资源，新 Actor 首次加载代码会有冷启动。

**执行顺序**

1. 备份数据库，用新版本运行 `pyscripts-db --init`，先完成增量迁移再切换网关。验证完成前暂缓发布使用 Config 的业务代码。校验现有服务、无配置调用记录、同步 REST、gRPC 和原始客户端行为。
2. 更新 SDK、探测任务和执行器。核对 [Ray job 分发](src/pyscripts/ray_client.py) 的 `sc_hook` 与开发 SDK 一致。内部执行参数已启用 V14 Actor 协议，更新 [旧 Actor 识别与排空](src/pyscripts/runtime/directory.py)，避免复用不理解新参数的常驻 Actor。能力未就绪时阻止带 Config 的版本激活。
3. 构建并替换包含管理 API 和 Web 的网关镜像，先在示例服务演练热更新与回滚。统计等待配置的版本数、配置冲突、绑定失败及快照缺失，日志只记录版本和操作标识。验证修改生产值无需重建代码或重启 Actor 后再逐步开放。
4. 业务配置出错时优先回滚到兼容的历史值。平台回退时先冻结配置写入和带 Config 的新发布，保留旧快照读取能力并排空相关任务。存在依赖 Config 的活动服务或未完成任务时，不能直接切回不支持注入的执行器。保留增量数据结构和配置历史。
