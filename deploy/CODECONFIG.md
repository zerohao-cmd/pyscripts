# CodeConfig 平台配置字段

在[应用配置](https://local-codeconfig.shrx.shop)填写值或选择公共字段并启用。键名区分大小写，值按字符串保存。列表使用 JSON 数组。未启用的字段采用下表的代码默认值，空字符串会作为实际值传入。

网关、数据库工具和 Ray 启动检查需要通过进程环境变量获取 `CONFIG_BASE_URL` 和 `CONFIG_TOKEN`。启动步骤见[部署指南](README.md#codeconfig)。这两项不属于远程模板。

## 环境差异

建议开发环境和集群使用各自的 CodeConfig 配置及应用 Token。以下示例对应本仓库的部署清单，请按实际环境调整。

| 字段 | 原生调试示例 | Kubernetes 示例 |
| --- | --- | --- |
| `PYSCRIPTS_RAY_ADDRESS` | `local` | `ray://pyscripts-ray-head-svc.pyscripts.svc.cluster.local:10001` |
| `PYSCRIPTS_RAY_USE_LABEL_SELECTOR` | `false` | `true` |
| `PYSCRIPTS_PUBLIC_BASE_URL` | `http://127.0.0.1:8000` | `http://192.168.0.10:30080` |
| `PYSCRIPTS_OBJECT_STORE_ENDPOINT_URL` | `http://object-store.example.internal:9000` | `http://192.168.0.11:19000` |
| `PYSCRIPTS_CONTRACT_CACHE_ROOT` | `/tmp/pyscripts-contracts` | `/var/lib/pyscripts/contracts` |
| `PYSCRIPTS_UI_DIST_PATH` | `ui/dist` | `/app/ui/dist` |

连接远程 Ray 时，按集群要求单独注入 `RAY_AUTH_MODE` 和 `RAY_AUTH_TOKEN`。KubeRay 从集群 Secret 提供认证信息。

数据库连接地址和分项密码二选一。启用对象存储时填写 Bucket 和端点，配置相应凭据。管理登录只涉及 Web 根地址和四个 OIDC 字段。请将管理员组设为 Authentik 中的实际组名。

## PostgreSQL

| 字段 | 代码默认值 | 用途 |
| --- | --- | --- |
| `PYSCRIPTS_DATABASE_URL` | 未设置 | 完整异步数据库连接地址，优先于数据库分项，未提供时需启用数据库密码。 |
| `PYSCRIPTS_DATABASE_HOST` | `192.168.0.11` | PostgreSQL 主机地址。必须能从控制面进程或容器访问。 |
| `PYSCRIPTS_DATABASE_PORT` | `5432` | PostgreSQL 监听端口，默认 5432。 |
| `PYSCRIPTS_DATABASE_NAME` | `pyscripts` | 数据库名称。需要提前创建，平台初始化只负责建表。 |
| `PYSCRIPTS_DATABASE_USER` | `pyscripts_adm` | 数据库账号。需具备业务表读写及初始化/升级所需权限。 |
| `PYSCRIPTS_DATABASE_PASSWORD` | 未设置 | 未启用完整数据库连接地址时必填的数据库密码。 |
| `PYSCRIPTS_DATABASE_ECHO` | `false` | 是否打印数据库 SQL，默认关闭。 |
| `PYSCRIPTS_AUTO_CREATE_SCHEMA` | `true` | 是否在启动时自动创建和升级表，关闭后需手动执行 pyscripts-db --init。 |

## Ray 与 Kubernetes

| 字段 | 代码默认值 | 用途 |
| --- | --- | --- |
| `PYSCRIPTS_RAY_ADDRESS` | `auto` | Ray 连接地址，集群部署填写 Ray Client 服务地址，本地可指定 local。 |
| `PYSCRIPTS_RAY_NAMESPACE` | `pyscripts` | Ray 命名空间，用于隔离和查找 Actor，与 Kubernetes 命名空间相互独立。 |
| `PYSCRIPTS_RAY_USE_LABEL_SELECTOR` | `true` | 是否强制按 Ray 节点标签调度。KubeRay 部署启用，本地无标签测试可关闭。 |
| `PYSCRIPTS_RAY_WORKER_POOL_LABEL_KEY` | `pyscripts.worker-pool` | 容器层 Worker Pool 的 Ray 节点标签键，必须与 KubeRay 配置一致。 |
| `PYSCRIPTS_RAY_NODE_ID_LABEL_KEY` | `ray.io/node-id` | 节点唯一身份标签键，用于 Compute 优先调度到已预热节点。 |
| `PYSCRIPTS_DEFAULT_WORKER_POOL` | `default` | 无标签本地模式提供的默认 Worker 类型名。不会创建 Kubernetes Worker。 |
| `PYSCRIPTS_KUBERAY_CLUSTER_NAME` | 未设置 | 需要读取的 RayCluster 名称。控制面在集群内有读取权限时用于发现所有声明的 Pool。 |
| `PYSCRIPTS_KUBERNETES_NAMESPACE` | 未设置 | RayCluster 所在 Kubernetes Namespace，用于 Worker Pool 发现。 |
| `PYSCRIPTS_KUBERNETES_SERVICE_ACCOUNT_ROOT` | `/var/run/secrets/kubernetes.io/serviceaccount` | 集群内读取 Kubernetes 服务账号凭据的挂载目录，用于发现 Worker Pool。 |
| `PYSCRIPTS_RUNTIME_ENV_SETUP_TIMEOUT_SECONDS` | `900` | Runtime Env 安装和初始化超时，单位秒。不等于业务请求执行超时。 |
| `PYSCRIPTS_REQUIRE_REGISTERED_RUNTIME_PROFILES` | `true` | 是否要求发布引用已注册且可用的运行环境。正常部署保持 true。 |

## 调度和调用

| 字段 | 代码默认值 | 用途 |
| --- | --- | --- |
| `PYSCRIPTS_ACTOR_MAX_PER_PROFILE` | `8` | 每个运行环境的 IO Actor 数量上限。增加前先确认 Worker 资源容量。 |
| `PYSCRIPTS_ACTOR_MAX_IO` | `100` | 单个 IO Actor 的最大并发数。同步 CPU 密集工作不应靠提高此值处理。 |
| `PYSCRIPTS_ACTOR_TARGET_IO_CONCURRENCY` | `50` | IO Actor 提前扩容的目标并发数，不能超过 ACTOR_MAX_IO。 |
| `PYSCRIPTS_ACTOR_HOT_REQUEST_RATE` | `0.5` | 环境进入 Hot 的请求频率阈值，单位次/秒。默认窗口 10 秒内 5 次约为 0.5。 |
| `PYSCRIPTS_ACTOR_REQUEST_RATE_WINDOW_SECONDS` | `10.0` | 请求频率统计的滑动窗口长度，单位秒。 |
| `PYSCRIPTS_ACTOR_WARM_SPARES` | `1` | 高需求环境预留的 Warm Actor 目标数量。仍受每环境 Actor 总上限限制。 |
| `PYSCRIPTS_ACTOR_DURATION_EWMA_ALPHA` | `0.2` | 执行耗时平滑系数，范围 (0,1]。越大越重视最近请求，用于估算扩容需求。 |
| `PYSCRIPTS_ACTOR_NUM_CPUS` | `1.0` | 每个 IO Actor 申请的 Ray 逻辑 CPU 数。Actor 存活期间会占用调度资源。 |
| `PYSCRIPTS_ACTOR_LEASE_TTL_SECONDS` | `15.0` | 未被执行消费的 IO 预留租约有效期，单位秒。 |
| `PYSCRIPTS_ACTOR_QUEUE_TIMEOUT_SECONDS` | `30.0` | 等待 IO 容量或 Compute 提交配额的最长时间，单位秒。 |
| `PYSCRIPTS_ACTOR_SCHEDULER_POLL_SECONDS` | `0.05` | 调度器等待可用 Actor 时的轮询间隔，单位秒，必须大于零。 |
| `PYSCRIPTS_ACTOR_HOT_IDLE_TIMEOUT_SECONDS` | `300.0` | 多余空闲 IO Actor 回收等待时间，单位秒。不回收正在执行请求的 Actor。 |
| `PYSCRIPTS_ACTOR_WARM_IDLE_TIMEOUT_SECONDS` | `1800.0` | 最后一个空闲 Warm Actor 回收等待时间，单位秒。不得小于 HOT_IDLE_TIMEOUT。 |
| `PYSCRIPTS_ACTOR_REAPER_INTERVAL_SECONDS` | `15.0` | IO Actor 空闲回收检查周期，单位秒。实际回收时点受此周期影响。 |
| `PYSCRIPTS_ACTOR_CACHE_ROOT` | `/tmp/pyscripts-runtime` | Ray Worker 上解压和缓存业务制品的本地目录。 |
| `PYSCRIPTS_COMPUTE_TASK_NUM_CPUS` | `1.0` | Compute Task 默认申请的 Ray 逻辑 CPU 数。Hook 的 num_cpus 可覆盖。 |
| `PYSCRIPTS_COMPUTE_TASK_NUM_GPUS` | `0.0` | Compute Task 默认申请的 Ray GPU 数。Hook 的 num_gpus 可覆盖，0 表示不申请。 |
| `PYSCRIPTS_COMPUTE_MAX_PENDING_PER_PROFILE` | `64` | 每环境控制面同时持有的 Compute 请求配额上限。配额持有到任务结束。 |
| `PYSCRIPTS_COMPUTE_PROFILE_AFFINITY` | `true` | 是否优先把 Compute 调度到相同环境已预热节点。回退仍不得跨 Worker Pool。 |
| `PYSCRIPTS_COMPUTE_WARM_NODES_PER_PROFILE` | `8` | 每个运行环境记录的 Compute 预热节点数量上限。 |
| `PYSCRIPTS_RUNTIME_PROFILE_RETIREMENT_TIMEOUT_SECONDS` | `600` | 停用环境后等待执行器释放/清理完成的超时，单位秒。 |
| `PYSCRIPTS_RUNTIME_PROFILE_RETIREMENT_RETRY_SECONDS` | `15` | 环境退休状态扫描和失败重试间隔，单位秒。启动时立即恢复 RETIRING 任务。 |
| `PYSCRIPTS_INVOCATION_TIMEOUT_SECONDS` | `300.0` | 未声明 `@hook(time_out=...)` 的接口使用该全局请求超时。单位秒，必须是有限正数。 |
| `PYSCRIPTS_INVOCATION_LOG_MAX_BYTES` | `65536` | 单次调用捕获 stdout/stderr 的总字节上限，默认 65536（64KiB）。超过会标记截断。 |
| `PYSCRIPTS_INVOCATION_LOG_CHUNK_BYTES` | `4096` | 捕获日志的分块大小，单位字节。 |
| `PYSCRIPTS_CAPTURE_STDERR` | `true` | 是否同时捕获 Python 标准错误流。stdout 的捕获不由此项关闭。 |

## 包源

| 字段 | 代码默认值 | 用途 |
| --- | --- | --- |
| `PYSCRIPTS_PRIVATE_PIP_INDEX_URL` | 未设置 | 平台私有 PyPI 主源，可带 URL 编码凭据。仅存部署配置，Worker 必须可达。 |
| `PYSCRIPTS_PRIVATE_PIP_EXTRA_INDEX_URLS` | `[]` | 私有包源的附加索引地址列表，填写 JSON 字符串数组。 |
| `PYSCRIPTS_PRIVATE_PIP_TRUSTED_HOSTS` | `[]` | pip 信任的主机列表，填写 JSON 字符串数组，仅用于可信内网主机。 |

## 管理端和 Webhook

首次启动网关时自动生成会话密钥并保存在数据库中。Cookie 名称固定为 `pyscripts_admin_session`，
根据 Web 根地址自动选择是否设置 Secure。管理会话最长 8 小时，期间自动刷新令牌，每 5 分钟复查管理员组权限。
这些行为无需配置。升级和失效规则见[部署指南](README.md#authentik-登录)。

| 字段 | 代码默认值 | 用途 |
| --- | --- | --- |
| `PYSCRIPTS_PUBLIC_BASE_URL` | 未设置 | **管理必填**。管理端浏览器实际访问的根地址，用于 Authentik 回调和 Git Webhook，须包含协议及端口（如有）。 |
| `PYSCRIPTS_WEBHOOK_MAX_BODY_BYTES` | `1048576` | Git Webhook 请求体的最大字节数，默认 1048576（1MiB）。 |
| `PYSCRIPTS_OIDC_ISSUER` | 未设置 | **管理必填**。Authentik OIDC 的 HTTPS Issuer，须与发现文档完全一致，保留末尾斜杠。 |
| `PYSCRIPTS_OIDC_CLIENT_ID` | 未设置 | **管理必填**。Authentik 为管理控制台分配的 OIDC 客户端 ID。 |
| `PYSCRIPTS_OIDC_CLIENT_SECRET` | 未设置 | **管理必填**。Authentik 机密客户端的 OIDC 客户端密钥，仅供网关交换授权码、刷新和撤销令牌。 |
| `PYSCRIPTS_OIDC_ADMIN_GROUP` | `pyscripts-admin` | 允许进入管理控制台的 Authentik 组名，须与 ID Token 和 UserInfo 的 groups 声明精确匹配。 |

## 对象存储

| 字段 | 代码默认值 | 用途 |
| --- | --- | --- |
| `PYSCRIPTS_OBJECT_STORE_ENABLED` | `false` | 是否将业务 ZIP、Proto 和 Descriptor 持久化到 S3。远程执行正常部署应启用。 |
| `PYSCRIPTS_OBJECT_STORE_ENDPOINT_URL` | 未设置 | S3 API 地址，与管理页面端口不同。控制面与 Ray Worker 都必须可达。 |
| `PYSCRIPTS_OBJECT_STORE_REGION` | `us-east-1` | S3 签名使用的区域名，须与对象存储服务配置兼容。 |
| `PYSCRIPTS_OBJECT_STORE_BUCKET` | 未设置 | 启用对象存储时必填的 Bucket 名称，须预先创建。 |
| `PYSCRIPTS_OBJECT_STORE_ARTIFACT_PREFIX` | `pyscripts/artifacts` | 业务 ZIP 和契约文件的对象键前缀。不要随意删除仍被 Revision 引用的对象。 |
| `PYSCRIPTS_OBJECT_STORE_ACCESS_KEY_ID` | 未设置 | S3 Access Key。使用专用最小权限凭据，不传给业务调用者。 |
| `PYSCRIPTS_OBJECT_STORE_SECRET_ACCESS_KEY` | 未设置 | S3 Secret Key。仅存部署配置，不提交 Git，也不直接传给 Ray Worker。 |
| `PYSCRIPTS_OBJECT_STORE_SESSION_TOKEN` | 未设置 | 可选 S3 临时凭据 Session Token。使用长期 Access Key 时通常不填写。 |
| `PYSCRIPTS_OBJECT_STORE_ADDRESSING_STYLE` | `path` | S3 寻址方式，支持 path 和 virtual。 |
| `PYSCRIPTS_OBJECT_STORE_VERIFY_SSL` | `true` | 控制面是否校验 S3 HTTPS 证书。生产保持 true，Worker 也需要信任下载地址证书。 |
| `PYSCRIPTS_OBJECT_STORE_PRESIGN_TTL_SECONDS` | `3600` | 预签名下载 URL 的有效期，单位秒。默认 3600，URL 不作为持久化文件地址。 |
| `PYSCRIPTS_OBJECT_STORE_CONNECT_TIMEOUT_SECONDS` | `10` | 控制面连接 S3 的超时，单位秒。 |
| `PYSCRIPTS_OBJECT_STORE_READ_TIMEOUT_SECONDS` | `120` | 控制面读取 S3 响应的超时，单位秒。 |

## 异步任务

未设置下列字段时自动使用代码默认值。新异步任务要求启用私有 S3 结果存储。请求只传给 Ray。同步接口无需额外的结果存储。

| 字段 | 代码默认值 | 用途 |
| --- | --- | --- |
| `PYSCRIPTS_SYNC_REST_TASK_ID` | true | 同步 REST 响应增加与 request_id 相同的 task_id 和可空的 error_detail。使用严格旧响应模型时可关闭，不影响异步接口。 |
| `PYSCRIPTS_TASK_SUBMISSION_ENABLED` | true | 接收新 ID。关闭后原 ID 仍可补交、查询和取结果。 |
| `PYSCRIPTS_TASK_CONCURRENCY` | 32 | 每个网关进程允许的异步并发数，含等待资源、执行和结果回写。超出时直接返回 429。 |
| `PYSCRIPTS_TASK_MAX_BYTES` | 4194304 | 请求与每种结果的字节上限，gRPC 还受收发上限约束。 |
| `PYSCRIPTS_TASK_RESULT_TTL_HOURS` | 24 | 终态起异步结果及其附带日志的保留小时数，取值 1–87600。 |
| `PYSCRIPTS_TASK_DEDUP_TTL_HOURS` | 168 | 终态起 ID 与状态保留小时数，取值 1–87600，须覆盖结果保留期。 |
| `PYSCRIPTS_TASK_CLEANUP_INTERVAL_SECONDS` | 300 | 数据库与 S3 独立清理的常规间隔秒数，取值 1–86400。满批时提前继续。 |
| `PYSCRIPTS_TASK_SHUTDOWN_SECONDS` | 45 | 关闭前等待在途任务结束的秒数。 |

## gRPC

| 字段 | 代码默认值 | 用途 |
| --- | --- | --- |
| `PYSCRIPTS_GRPC_ENABLED` | `true` | 是否启动业务 gRPC 网关。关闭不影响 REST 监听。 |
| `PYSCRIPTS_GRPC_HOST` | `0.0.0.0` | 原生运行时 gRPC 的监听地址。K8s 固定为 0.0.0.0。 |
| `PYSCRIPTS_GRPC_PORT` | `50051` | 原生运行时 gRPC 的监听端口。K8s 固定为 50051。 |
| `PYSCRIPTS_GRPC_SHUTDOWN_GRACE_SECONDS` | `10.0` | gRPC 优雅退出等待时间，单位秒。 |
| `PYSCRIPTS_GRPC_ROUTE_REFRESH_SECONDS` | `5.0` | gRPC 路由快照的周期刷新间隔，单位秒。发布操作也会主动刷新。 |
| `PYSCRIPTS_GRPC_MAX_RECEIVE_MESSAGE_BYTES` | `4194304` | gRPC 单条接收消息上限，单位字节。默认 4194304（4MiB），客户端限制也需匹配。 |
| `PYSCRIPTS_GRPC_MAX_SEND_MESSAGE_BYTES` | `4194304` | gRPC 单条发送消息上限，单位字节。默认 4194304（4MiB），大 ArrowTable 需另评估内存。 |

## 契约与 Web 界面

| 字段 | 代码默认值 | 用途 |
| --- | --- | --- |
| `PYSCRIPTS_CONTRACT_CACHE_ROOT` | `/tmp/pyscripts-contracts` | 本地 Proto/Descriptor 构建缓存目录。已发布契约存入 S3，K8s 使用 emptyDir。 |
| `PYSCRIPTS_SERVE_UI` | `true` | 是否由 FastAPI 托管编译后的 Web UI。启用时仍需要存在构建产物。 |
| `PYSCRIPTS_UI_DIST_PATH` | `ui/dist` | Web UI 构建产物目录。原生运行为 ui/dist，镜像中为 /app/ui/dist。 |
