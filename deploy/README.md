# 项目部署指南

正式部署统一使用 **Kubernetes/K3s**，网关同时提供 REST、原生 gRPC 和 Web UI。
Dockerfile 只负责构建镜像；测试直接运行 Python 和 Ray 进程。
PostgreSQL 与 S3 使用已有服务。本指南从空的 `pyscripts` namespace 开始，
不要求手动复制 Ray token，也不对外开放 Ray Client、Dashboard 或 GCS。

`deploy/k8s` 中的文件作为配置示例，部署前按实际环境审阅并修改。
镜像构建在开发机完成，管理机只需部署文件；目标机没有 Git 时，
可通过 SCP/SFTP 传输 `deploy` 目录并保留内部结构。
下面的命令均相对于包含 `deploy` 目录的工作目录执行。

## 1. 准备基础设施

需要：

- 可用 Kubernetes/K3s，管理主机安装 kubectl 与 Helm。
- 已有 PostgreSQL 数据库 `pyscripts`，应用账号可建表及读写；已有私有 S3 Bucket `pyscripts`。
- 节点能拉取网关与 Ray 镜像。网关能访问 CodeConfig、数据库、S3 和 HTTP/HTTPS Git，Worker 能访问 S3 和 PyPI。
- 首次启动建议至少给本系统预留 8 CPU、19Gi 内存，以及 Worker 运行环境缓存所需磁盘。
  其他 Pod、Kubernetes 和操作系统的开销另外预留。

应用初始化表，不创建数据库或 Bucket。没有数据库时，由数据库管理员执行：

```sql
CREATE ROLE pyscripts_adm LOGIN;
\password pyscripts_adm
CREATE DATABASE pyscripts OWNER pyscripts_adm;
\connect pyscripts
GRANT USAGE, CREATE ON SCHEMA public TO pyscripts_adm;
```

## 2. 构建并准备镜像

基线固定为 **KubeRay 1.7.0、Ray 2.58.0、Python 3.12**。
网关依赖和 Ray 镜像必须同时更新版本，不单独升级。

使用 Podman，在项目根目录构建并推送到内网 HTTPS 镜像仓库。
镜像名为 `pyscripts/gateway`，下例以 x86_64 节点为目标；ARM64 节点改用 `linux/arm64`：

```bash
# 仓库需要认证时登录；匿名仓库跳过。
podman login 192.168.0.11:15000
podman build --layers --platform linux/amd64 -f Dockerfile \
  -t 192.168.0.11:15000/pyscripts/gateway:0.1.1 .
podman push 192.168.0.11:15000/pyscripts/gateway:0.1.1
```

登录、构建和推送使用同一个用户。Dockerfile 自动编译 Web UI，不需要另起前端容器。
构建使用锁定的 Python 依赖，发布 Hook 的内网包源不会成为默认构建包源。

仓库使用自签名证书时，将签发 CA（直接自签时为服务器证书）安装到
`/etc/containers/certs.d/192.168.0.11:15000/ca.crt`，然后重新登录。
临时上传可在 `podman login` 和 `podman push` 命令中添加 `--tls-verify=false`；
连接仍使用 HTTPS，但不校验证书。构建命令不需要此参数。

若拉取 Docker Hub 基础镜像超时，先确认构建主机能访问代理。WSL 使用 Windows 代理时，
Windows 仅监听 `127.0.0.1` 的端口可能无法从 WSL 访问；开启代理软件的 Allow LAN，
并使用从 WSL 可访问的 Windows IP。可通过 `ip route show default` 查找当前 NAT 网关。
验证代理时使用 `curl --noproxy '' --proxy http://代理IP:7890 -i https://registry-1.docker.io/v2/`，
返回 401 表示镜像仓库可访问；不要使用 `--noproxy '*'`，它会绕过代理。

将下例中的 `代理IP` 替换为已验证可达的地址（写法兼容 Bash/Fish）：

```bash
env HTTP_PROXY=http://代理IP:7890 HTTPS_PROXY=http://代理IP:7890 \
  http_proxy=http://代理IP:7890 https_proxy=http://代理IP:7890 \
  ALL_PROXY= all_proxy= \
  NO_PROXY=localhost,127.0.0.1,192.168.0.11 \
  no_proxy=localhost,127.0.0.1,192.168.0.11 \
  podman build --layers --platform linux/amd64 -f Dockerfile \
    -t 192.168.0.11:15000/pyscripts/gateway:0.1.1 .
```

Podman 默认将代理变量传入构建容器。如果使用构建主机环回地址上的代理，
在构建命令中加 `--network=host`，让构建阶段也能访问该端口。
代理变量无需写入 Dockerfile。详见 [Podman 构建代理配置](https://docs.podman.io/en/v4.9.3/markdown/podman-build.1.html#http-proxy)。

[kustomization.yaml](./k8s/base/kustomization.yaml) 已配置同一镜像地址：

```yaml
images:
  - name: pyscripts-gateway
    newName: 192.168.0.11:15000/pyscripts/gateway
    newTag: "0.1.1"
```

每次更新使用新 tag，避免同 tag 的旧缓存。需要认证的私有仓库可按下节在每个 K3s 节点
配置仓库认证；也可在 `pyscripts` namespace 创建拉取凭据，
并在 `deploy/k8s/base/control-plane.yaml` 的 Pod `spec.imagePullSecrets` 引用；
Ray 镜像若也使用私有仓库，在对应 Head/Worker Pod 模板中同样配置。
单节点 K3s 可用 `podman save --format docker-archive -o gateway.tar 镜像名` 导出镜像，
再用 `sudo k3s ctr images import gateway.tar` 导入；
多节点需每个节点导入，通常使用镜像仓库更方便。

Podman 的证书信任不会自动传递给 K3s。在每个拉取镜像的节点，将 CA 文件复制到
`/etc/rancher/k3s/registry-ca.crt`，并向 `/etc/rancher/k3s/registries.yaml` 合并：

```yaml
configs:
  "192.168.0.11:15000":
    auth:
      username: admin
      password: "实际仓库密码"
    tls:
      ca_file: /etc/rancher/k3s/registry-ca.crt
```

匿名拉取时省略 `auth`。配置文件含凭据，应执行
`sudo chmod 600 /etc/rancher/k3s/registries.yaml`。
若暂时没有 CA 文件，可将 `tls` 下的 `ca_file` 替换为 `insecure_skip_verify: true`，
对应本次 Podman 上传使用的跳过证书校验方式，连接仍为 HTTPS。
然后按节点角色重启 `k3s` 或 `k3s-agent`。HTTPS 是默认协议，不配置 HTTP endpoint。
证书还需覆盖访问 IP；若证书只覆盖域名，应统一使用证书中的仓库域名。
详见 [K3s 私有仓库配置](https://docs.k3s.io/installation/private-registry)。

除了网关镜像，节点还需能拉取 `docker.io/rayproject/ray:2.58.0-py312`
和 `quay.io/kuberay/operator:v1.7.0`。无法访问公共仓库时，在可访问公共仓库的构建机
执行以下命令（Podman 代理需先配置可达）：

```bash
podman pull docker.io/rayproject/ray:2.58.0-py312
podman tag docker.io/rayproject/ray:2.58.0-py312 \
  192.168.0.11:15000/pyscripts/ray:2.58.0-py312
podman push --tls-verify=false 192.168.0.11:15000/pyscripts/ray:2.58.0-py312
podman pull quay.io/kuberay/operator:v1.7.0
podman tag quay.io/kuberay/operator:v1.7.0 \
  192.168.0.11:15000/pyscripts/kuberay-operator:v1.7.0
podman push --tls-verify=false 192.168.0.11:15000/pyscripts/kuberay-operator:v1.7.0
```

然后将 `base/raycluster.yaml` 中 Head/Worker 的两处 `image` 改为
`192.168.0.11:15000/pyscripts/ray:2.58.0-py312`；下一节的 Helm 安装命令增加
`--set image.repository=192.168.0.11:15000/pyscripts/kuberay-operator --set image.tag=v1.7.0`。
以上两种辅助镜像尚未搬运；当前仓库已完成上传的是网关镜像。

## 3. 配置 CodeConfig 并安装 KubeRay

### CodeConfig

网关、`pyscripts-db` 和 Ray 启动检查只通过 CodeConfig 获取平台配置。所有进程都必须收到以下两个环境变量。

| 环境变量 | 内容 |
| --- | --- |
| `CONFIG_BASE_URL` | CodeConfig 根地址，例如 `https://local-codeconfig.shrx.shop`。不附加路径、查询参数或账号密码 |
| `CONFIG_TOKEN` | 目标配置的应用 Token，以 `cfg_` 开头。AI Token 只用于维护模板 |

1. 在 [CodeConfig](https://local-codeconfig.shrx.shop) 的「应用配置」中，由所有者或管理员按[字段参考](CODECONFIG.md)填写值或选择公共字段，勾选「启用」并保存。新建字段默认未启用。
2. 键名区分大小写。值按字符串保存，布尔量用 `true` 或 `false`，列表用 JSON 数组文本。可选字段留在未启用状态时使用代码默认值，空字符串会作为实际值传入。
3. 从「Token 与调用示例」获取应用 Token，按下方步骤注入进程。启动配置不再读取 `.env` 文件和本地 `PYSCRIPTS_*` 环境变量，旧的 `pyscripts-config-*` 文件挂载已移除。

| 配置范围 | 启用要求 |
| --- | --- |
| 数据库 | 启用 `PYSCRIPTS_DATABASE_URL` 或 `PYSCRIPTS_DATABASE_PASSWORD` 二者之一。完整地址优先。分项方式还需核对主机、端口、库名和账号 |
| 管理登录 | 启用 `PYSCRIPTS_PUBLIC_BASE_URL`、`PYSCRIPTS_OIDC_ISSUER`、`PYSCRIPTS_OIDC_CLIENT_ID`、`PYSCRIPTS_OIDC_CLIENT_SECRET` 和 `PYSCRIPTS_OIDC_ADMIN_GROUP`。会话密钥由网关首次启动时生成并持久化到数据库 |
| Ray 与存储 | 在 K8s 启用集群实际的 `PYSCRIPTS_RAY_ADDRESS`，核对节点标签、Worker Pool 和缓存目录。远程 Worker 需要可达的对象存储，启用 S3 时配置 Bucket、API 端点和凭据 |

业务脚本的 `@config`、版本和执行快照仍由平台管理。KubeRay 单独提供 `RAY_AUTH_MODE` 和 `RAY_AUTH_TOKEN`。镜像与 Service 端口由部署清单管理。

### 注入环境变量

原生进程可以由密钥管理系统注入上述两项。手工启动时在 Bash 中执行以下命令，按提示输入应用 Token。
请关闭命令跟踪，避免把凭据写入终端历史和日志。

```bash
set +x
export CONFIG_BASE_URL=https://local-codeconfig.shrx.shop
read -rs -p 'CodeConfig application token > ' CONFIG_TOKEN
printf '\n'
export CONFIG_TOKEN
```

Kubernetes 使用 `pyscripts` 命名空间下的 `pyscripts-codeconfig` Secret。网关与
`wait-for-ray` 通过 `secretKeyRef` 分别获取两项环境变量。若由外部密钥管理系统维护该 Secret，
直接配置对应的两个键即可。手工部署时，在已设置以上变量的终端执行以下命令。

```bash
kubectl create namespace pyscripts --dry-run=client -o yaml | kubectl apply -f -
printf 'CONFIG_BASE_URL=%s\nCONFIG_TOKEN=%s\n' "${CONFIG_BASE_URL:?}" "${CONFIG_TOKEN:?}" |
  kubectl -n pyscripts create secret generic pyscripts-codeconfig \
    --from-env-file=/dev/stdin --dry-run=client -o yaml |
  kubectl apply --server-side -f -
unset CONFIG_TOKEN
```

配置服务必须能从网关及启动检查容器访问。启动时向根地址下的 `/api/v1/config` 发起 HTTPS 请求。
仅本机回环地址允许 HTTP 测试。使用内部 CA 时可通过进程环境变量 `SSL_CERT_FILE` 指定受信任的证书包。
数据库和 S3 地址也需从 Pod 可达，预签名下载地址须同时对网关与 Ray Worker 可用。

**生效时机**　每个进程启动时读取一次配置。缺少任一启动变量、令牌无效、连接失败、
没有启用受支持的字段或类型校验失败时，进程停止启动。修改远程配置或轮换 Token 后，
按[更新步骤](#7-更新和排障)重启网关。重启前已有进程继续使用原快照。

### 安装 KubeRay

安装 Operator；已有 1.7.0 时跳过：

```bash
helm repo add kuberay https://ray-project.github.io/kuberay-helm/
helm repo update
helm upgrade --install kuberay-operator kuberay/kuberay-operator \
  --version 1.7.0 \
  --namespace kuberay-system --create-namespace \
  --wait --timeout 10m
kubectl wait --for=condition=Established crd/rayclusters.ray.io --timeout=120s
```

### Authentik 登录

Web 管理端只接受 Authentik OIDC 登录。以下示例使用内网 HTTP 管理地址
`http://192.168.0.10:30080`。请替换成浏览器能直接打开的固定地址，Web 和 REST 共用此入口。
业务 REST 和明文 gRPC 继续使用平台 API Token。

1. 在 Authentik 中创建 `pyscripts-admin` 组，添加获准管理平台的用户。该组成员拥有全部管理权限。
2. 创建应用，Slug 使用 `pyscripts`，绑定 [OAuth2/OpenID Provider](https://docs.goauthentik.io/add-secure-apps/providers/oauth2/)。
   选择 Confidential 客户端、授权码和刷新令牌两种授权方式，使用 RSA 签名证书（RS256）。
   将应用访问策略限制到管理员组。访问令牌有效期设为 `hours=1`，刷新令牌有效期设为 `hours=8`。
   刷新令牌轮换阈值和复用宽限期均设为 `seconds=0`，开启复用时撤销同一授权下所有令牌的选项。
3. 在 Redirect URIs 选择 Strict，精确填写 `http://192.168.0.10:30080/auth/oidc/callback`。
   协议、主机、端口和路径必须匹配，不使用通配符或末尾斜杠。原生默认地址对应
   `http://127.0.0.1:8000/auth/oidc/callback`。
4. 使用按应用区分的 Issuer，启用 **Include claims in id_token**，选择 `openid`、`profile`、`email` 和 `offline_access`
   [作用域映射](https://docs.goauthentik.io/add-secure-apps/providers/property-mappings/)。
   确认 ID Token 和 UserInfo 的 `groups` 是包含当前组名的数组。组名区分大小写。
   UserInfo 的 `sub` 必须与 ID Token 一致。组映射应根据当前用户的有效成员身份动态生成。
5. 将以下五个字段填入 CodeConfig 并启用。管理员组请使用实际组名，例如 `DL_pyscripts_admin`。
   Issuer 应与发现文档中的 `issuer` 完全一致，包括末尾的 `/`。

```text
PYSCRIPTS_PUBLIC_BASE_URL=http://192.168.0.10:30080
PYSCRIPTS_OIDC_ISSUER=https://auth.example.com/application/o/pyscripts/
PYSCRIPTS_OIDC_CLIENT_ID=填写提供方的客户端ID
PYSCRIPTS_OIDC_CLIENT_SECRET=填写提供方的客户端密钥
PYSCRIPTS_OIDC_ADMIN_GROUP=pyscripts-admin
```

浏览器和网关都需要通过 HTTPS 访问 Authentik。发现文档、授权、Token、UserInfo、撤销和 JWKS 端点须与 Issuer 同源。
若使用内部 CA，请使浏览器和网关信任签发证书的 CA。网关可通过进程环境变量 `SSL_CERT_FILE`
指向挂载的 CA 证书包。

**明文风险**　HTTP 回调不满足 [RFC 9700 §2.6](https://www.rfc-editor.org/rfc/rfc9700.html#section-2.6)
对 Web 客户端的要求。即使使用 PKCE，网络中的攻击者仍可篡改登录页面或窃取会话 Cookie。
仅在受控内网或加密隧道中开放该入口，限制能访问网关的来源，代理访问日志也应省略回调查询参数。
如果 Authentik 实例策略禁止 HTTP 回调，管理端将无法通过该地址登录。

**升级与验收**

- 删除部署配置中的旧 `PYSCRIPTS_ADMIN_PASSWORD`。启动时自动建表，关闭自动建表时先运行
  `pyscripts-db --init`。网关首次启动时生成 32 字节随机密钥，保存在 `web_session_keys` 中，
  后续启动复用。请保护数据库和备份。会话表 `admin_sessions` 保存 Cookie 摘要、加密的 OIDC
  凭据和复查时间。升级时清除无法复查的旧会话，保留 `admin_users` 和业务 API Token。
  历史 `admin_credentials` 表保留且不再读取。
- `GET /auth/providers` 的 `oidc: true` 表示本地配置已就绪。缺少必填项时，管理接口返回 503，
  健康检查和业务接口仍可用。还需用管理员和非管理员分别验证登录和拒绝访问。
- 登录过程中用于校验回调的状态只在当前网关进程保留 5 分钟。保持单实例、单进程，
  中途重启或超时需重新登录。已完成的登录使用数据库会话。平台以 Issuer 和 `sub` 识别账号。
- 本地会话固定为 8 小时。访问令牌有效期为 1 小时时，到期前 90 秒内的首次管理请求会触发刷新。
  空闲期间已过期的访问令牌也可以在下次请求时刷新。刷新前提是本地会话与刷新令牌均有效。
  网关会加密保存轮换后的令牌，复查失败时不会延长会话。未获刷新令牌的旧会话需要重新登录一次。
- 距上次验证已满 5 分钟或刚刚刷新令牌时，网关会先通过 Authentik UserInfo 复查 `sub`
  和管理员组，成功后才放行。
  前台页面每分钟查询一次 `/auth/session`，切回页面时也会查询。空闲会话在下次使用前复查。
- 移出管理员组、刷新令牌失效或主体不匹配时，网关撤销当前会话并返回 401。临时网络故障或
  Authentik 服务异常时返回 503，不延长复查期限。
- 控制台「退出」会先删除当前平台会话，再请求 Authentik 撤销对应的刷新令牌和访问令牌。
  远端撤销失败会记录告警，本地退出仍然生效。共享设备上还需单独退出 Authentik 单点登录。
  如需紧急终止所有本地管理会话，可清空 `admin_sessions` 表。此操作不会调用远端撤销接口。

## 4. 手动启动服务

先按第 2 节配置节点仓库访问，按第 3 节安装 KubeRay 并填写凭据。
审阅 `deploy/k8s/base` 和选定的 overlay 后，手动执行下列命令。

### 内网直接访问

完成镜像和凭据配置后，执行：

```bash
kubectl kustomize deploy/k8s/overlays/lan >/dev/null
kubectl apply -k deploy/k8s/overlays/lan
kubectl -n pyscripts rollout status deployment/pyscripts --timeout=900s
kubectl -n pyscripts get raycluster,pods,svc
```

入口：

| 服务 | 内网入口 |
| --- | --- |
| Web UI + REST + API 文档 | `http://节点IP:30080`，文档路径 `/api-docs` |
| 原生 gRPC | `节点IP:30551` |
| Ray Client / Dashboard / GCS | 仅集群内，没有外部 NodePort |

LAN 模式使用明文 HTTP/gRPC，只适用于受控内网；公网和跨不可信网络使用下一节的 TLS 入口。
Web UI 与 REST 共用端口，不需要独立前端服务。

KubeRay 创建 token Secret `pyscripts-ray`，网关和启动检查通过 `secretKeyRef`
引用其 `auth_token`；认证模式为 token，不需要把 token 写入应用凭据文件。
网关启动前实际验证 Ray 认证连接，并等待 `default` Worker 可用。
数据库建表在应用启动时执行；凭据错误、依赖不可达会让启动/就绪检查失败，见排障章节。
认证机制见 [KubeRay token 配置](https://docs.ray.io/en/latest/cluster/kubernetes/user-guides/kuberay-auth.html)。

### 网关就绪与断线恢复

在 K3s 的 `ray://` 部署中，`/health/ready` 同时检查数据库连接和当前 Ray
任务的 Router 路由确认。首次确认前、连接中断、路由发布失败或连续 30 秒没有新确认时，
就绪探针返回 503。探针复用定期路由刷新结果，不会执行用户脚本。它无法验证每个业务依赖或
Worker 的剩余容量。`/health/live` 仅检查 HTTP 进程能否响应。

断线后，网关会在下次路由刷新或新请求到来时重新连接，并用最新路由重建 Router。
即使没有流量也能恢复就绪。已提交的业务请求不会自动重放。重试前请先核对调用 ID 和
下游处理结果。使用 `auto` 或 `local` 的本地开发环境在首次调度前按需连接 Ray。

### K3s/Traefik 的 HTTPS 和 gRPC TLS

K3s 默认 Traefik 可以让两个域名共用外部 `443`。
编辑 `deploy/k8s/overlays/tls/ingress.yaml` 的两个真实域名和相应 `tls.hosts`，
将 DNS 指向入口地址，并准备覆盖两个域名的证书。
在 CodeConfig 设置 `PYSCRIPTS_PUBLIC_BASE_URL=https://实际Web域名`，网关会自动启用 Cookie 的 Secure 属性。

```bash
kubectl create namespace pyscripts --dry-run=client -o yaml | kubectl apply -f -
kubectl -n pyscripts create secret tls pyscripts-tls \
  --cert=/实际路径/fullchain.pem --key=/实际路径/privkey.pem
kubectl apply -k deploy/k8s/overlays/tls
kubectl -n pyscripts rollout status deployment/pyscripts --timeout=900s
```

此模式两个应用 Service 都为 ClusterIP，仅通过 TLS Ingress 对外；
Web UI/REST 使用 Web 域名，gRPC 使用 gRPC 域名，均为 `443`。
gRPC Service 配置 `h2c` 上游，代理负责 TLS 终止；HTTPS 管理入口自动为会话 Cookie 启用 Secure。
其他入口控制器需按其文档配置 gRPC 上游协议，不直接套用 Traefik 注解。
上游协议说明见 [Traefik Kubernetes Ingress 文档](https://doc.traefik.io/traefik/routing/providers/kubernetes-ingress/)。

只需集群内部 Service 时使用 `kubectl apply -k deploy/k8s/base`。

## 5. 资源、持久化和运行边界

| 容器 | CPU request / limit | 内存 request / limit | 说明 |
| --- | --- | --- | --- |
| 网关 | 500m / 2 | 512Mi / 2Gi | 单实例、单 Uvicorn worker，HTTP/gRPC/UI 共用进程 |
| 网关 Ray 启动检查 | 100m / 1 | 256Mi / 1Gi | initContainer，执行后退出，不与网关并行 |
| Ray Head | 1 / 2 | 4Gi / 4Gi | 业务逻辑 CPU 为 0；对象存储 256Mi |
| Autoscaler | 250m / 500m | 256Mi / 512Mi | 扩缩容管理 |
| 单个 Worker | 6 / 不设置 | 12Gi / 12Gi | 逻辑 CPU 6，对象存储 3Gi，任务内存调度预算 7Gi |

初始 1 个 Worker，最少 1 个，最多 10 个。起步总 requests 约 **7.75 CPU、16.75Gi**，
内存 limits 合计 **18.5Gi**；10 个 Worker 时 requests 约 **61.75 CPU、124.75Gi**，
内存 limits 合计 **126.5Gi**。Worker 未设置 CPU limit，因此不存在固定的总 CPU limit。
以上不含 Operator 和其他基础设施。
`maxReplicas=10` 是模板上限，应按实际节点容量降低或提高，不代表有这么多物理资源。

Worker 以 **6 CPU / 12Gi** 作为 IO Actor → Compute 链路的压测起点。
CPU request 供 Kubernetes 分配节点容量；省略 CPU limit 可利用节点的空闲 CPU，
避免 CPU 配额节流，但共享节点上的 CPU 竞争仍会影响运行速度。
显式设置 `num-cpus=6`，Ray 仍按 6 个逻辑 CPU 调度，不会因为能使用更多物理 CPU 而增加调度容量。
此做法符合 [Ray 官方资源配置建议](https://docs.ray.io/en/latest/cluster/kubernetes/user-guides/config.html)。
更多 CPU 槽位有助于 Actor 与 Compute 共用一个 Worker，但不能保证同节点执行；
Actor 终身占用声明的 CPU，等待子任务时也不释放，需给 Compute 留出逻辑 CPU 容量。

Head/Worker 的 `/dev/shm` 上限为 384Mi/3584Mi，实际使用计入容器内存 limit。
Worker 的 12Gi 预算初步分为对象存储 3Gi、任务/Actor 堆内存 7Gi，以及约 2Gi 的 Ray 进程等开销；
`/dev/shm` 上限包含对象存储空间，不额外增加 3.5Gi 内存预算，后续按 Arrow 数据量和峰值内存调整。
Worker 的任务 `memory` 是调度预算，只有任务声明内存需求才参与该资源调度，
当前业务任务未声明该需求，因此 7Gi 不限制其并发或实际用量；总内存仍受 12Gi 容器限制。
改变 Worker CPU 时同步改 `num-cpus` 和 CPU request；如设置 CPU limit，也应一并核对。

网关临时目录和契约编译缓存使用 emptyDir，分别限制 2Gi；容器临时存储
request 1Gi / limit 6Gi。已发布 Artifact、Proto 和 Descriptor 存于 S3，
数据库保存业务状态，故网关不需要本地持久卷。Worker 的运行环境缓存上限 20Gi，
部署前保证节点磁盘空间，并观察临时存储压力。

```bash
kubectl get nodes -o custom-columns=NAME:.metadata.name,CPU:.status.allocatable.cpu,MEMORY:.status.allocatable.memory
kubectl describe nodes
kubectl -n pyscripts top pods --containers
```

`top` 需要 Metrics Server。按每个节点扣除其他 Pod、Head/网关等预算后的剩余容量，
估算 Worker 数 `min(floor(剩余 CPU/6), floor(剩余内存/12Gi))`，再汇总各节点。
预留满负载内存和必要的 CPU 余量，不只看空闲时使用量。

网关使用 **Recreate**：更新会先停止旧实例，因此有短暂不可用；
当前发布、Actor 管理和后台任务尚不支持多副本协调，不修改 replicas 或启用 HPA。
网关的 liveness 只检查进程，readiness 检查数据库；Ray/S3 仍需业务验收。
退出宽限期 90 秒，HTTP 优雅退出最多 60 秒，gRPC 宽限期 30 秒。

Ray 入站 NetworkPolicy 仅允许同集群 Ray Pod 和本 namespace 网关，
保留出站访问供 DNS、S3、PyPI 与 Autoscaler 使用。需要 CNI 支持 NetworkPolicy；
默认 K3s 支持，禁用网络策略控制器时应自行补充隔离。
认证、业务 API Token 和管理员登录分别保留。

## 6. 发布与验收

### 新增非 default 的底层 Worker 类型

在 `deploy/k8s/base/raycluster.yaml` 的 `spec.workerGroupSpecs` 中复制完整
`default-workers` 条目，新增一个 Worker Group。例如 `analytics` 类型，
在副本中修改以下字段，其余 `rayStartParams`、容器和卷配置按原条目保留：

```yaml
- groupName: analytics-workers
  replicas: 0
  minReplicas: 0
  maxReplicas: 3
  labels:
    pyscripts.worker-pool: analytics
  # rayStartParams、template 等字段从 default-workers 完整复制。
```

这是字段修改示例，不作为独立 RayCluster 文件应用。
`groupName` 是 KubeRay 的分组名称，`labels.pyscripts.worker-pool` 的值才是应用中的
Worker 类型名；每个分组的类型名应唯一。标签应放在 Worker Group 顶层的 `labels`，
KubeRay 会同步到 Ray 节点和 Pod，不要只添加 Pod metadata 标签。

如果类型需要不同系统依赖，修改该 Group 的容器镜像，但保持 Ray 2.58.0、Python 3.12
与 Head 一致。调整 CPU 时同时修改容器 CPU request 和 `rayStartParams.num-cpus`，
若设置了 CPU limit 也需一并核对；
调整内存时一并核对对象存储、任务调度内存和 `/dev/shm` 预算。
需要指定物理节点时，可给节点打标签，并在该 Group 的 `template.spec.nodeSelector` 配置匹配值。

保留平台配置中的 `PYSCRIPTS_RAY_USE_LABEL_SELECTOR=true`，按选定入口重新手动
`kubectl apply -k deploy/k8s/overlays/lan`（TLS 模式使用相应目录）。
刷新 Web UI，在创建运行环境版本时将 Worker 类型选择为 `analytics`；
API 请求则显式传入 `worker_pool: analytics`。
环境验证、IO Actor 和 Compute Task 都按此类型的 Ray 标签调度。

当前 K8s 模式从 RayCluster 声明发现 Worker 类型，因此初始 0 个 Pod 时仍可选择；
运行环境验证和任务需求会由 Autoscaler v2 触发扩容，节点须有足够资源。
新增类型并保留 default 时不用改 `PYSCRIPTS_DEFAULT_WORKER_POOL`。
若移除 default、只使用新类型，将平台配置的 `PYSCRIPTS_DEFAULT_WORKER_POOL`
改为 `analytics`，并让该类型的 `replicas`/`minReplicas` 至少为 1，
使网关启动检查能找到可用 Worker；API 请求也需显式指定新类型。

标签调度说明见 [Ray label selector](https://docs.ray.io/en/latest/ray-core/scheduling/labels.html)。

### 服务发布与业务调用

```bash
curl --fail http://节点IP:30080/health/ready
kubectl -n pyscripts exec deployment/pyscripts -- pyscripts-db
kubectl -n pyscripts logs deployment/pyscripts -c wait-for-ray
```

Web UI 点击「使用 Authentik 登录」，完成验证后核对左下角的用户名。
创建运行环境（Python 3.12、default Pool），验证后创建服务，
填写 HTTP/HTTPS Git 地址、跟踪分支并发布。
脚本按 [Hook 接入规范](../pyproject_interface.md) 声明接口和 runtime。

创建业务 API Token，再进行一次实际 REST 调用，例如：

```bash
read -r -s -p 'API Token: ' PYSCRIPTS_TEST_TOKEN
curl --fail-with-body 'http://节点IP:30080/v1/services/example/add' \
  -H "Authorization: Bearer ${PYSCRIPTS_TEST_TOKEN}" \
  -H 'Content-Type: application/json' --data '{"a":1,"b":2}'
unset PYSCRIPTS_TEST_TOKEN
```

替换 `example/add` 和参数为实际接口。TLS 部署使用 HTTPS 地址。
gRPC 从服务详情下载 Proto、生成对应语言的 Stub，附加
`metadata=(("authorization", "Bearer pst_..."),)`；TLS 客户端连接 gRPC 域名的 443。
在调用记录检查执行状态，在调用响应检查结果和日志。**探针成功不等于完整 Ray/S3 链路通过。**

### 异步任务升级

1. 备份 PostgreSQL，停止上游新提交，等待旧网关的任务结束。保持单副本、单 worker、Recreate。进程退出默认等待在途任务 45 秒。长任务需提前排空或调整终止宽限期。本版使用 v16 IO Actor，确认旧版排空后回收旧 Actor。
2. 旧网关退出后运行数据库升级。自动建表关闭时，先用新版镜像运行一次 `pyscripts-db --init`。初始化账号需要 DDL、函数和触发器权限。新版检查 `task_schema` 的版本号。保护触发器 `protect_task_history` 防止旧同步网关按保留数误删异步任务。
3. 如果曾使用实验性持久队列版本，升级会将旧调度字段存档到 `legacy_task_schedule`，保留既有载荷和结果引用，并禁止旧调度器启动。未完成任务会转为 `OUTCOME_UNKNOWN`，不重放输入。原内联结果仍可读，旧载荷按期清理。升级后不要混跑实验性队列网关。
4. 新异步任务需要启用对象存储，授予网关对 `<artifact_prefix>/private-tasks/` 的 PutObject、GetObject 和 DeleteObject 权限。禁止公开读，不向 Worker 分发存储凭据。默认每种表示最大 4 MiB，需同时核对 gRPC 收发大小。保留旧结果使用的桶、前缀和权限。
5. 网关只记录请求摘要和版本，参数直接交给 Ray，收到 Router 确认后才返回首次注册成功。无需重新发布旧服务。首次下载任务包时按旧契约生成并缓存，原同步 Proto 保持不变。新调用日志随结果交付。详见 [CodeConfig 字段表](CODECONFIG.md#异步任务)。
6. 未配置 S3 时，新 ID 注册返回 503 或 UNAVAILABLE。执行后存储失败仅重试结果写入，连续失败时记录 `RESULT_STORAGE_FAILED` 并暂停新注册 15 秒。该限制不影响同步接口和状态查询。同步调用若需从 S3 下载业务制品仍依赖原存储。不要仅凭健康检查判断 S3 可写。
7. 检查首页的资源等待、最近派发、在途核查、清理与待核查数量。后台每 15 秒检查超期记录。遇到 `OUTCOME_UNKNOWN` 时按 ID 核对 Ray 及业务系统，确认结束后通过管理端或 `POST /admin/tasks/{task_id}/reconcile` 解除保护。确认不会改写业务结果或重跑任务。

#### 按 Endpoint 注册 REST 任务

已运行任务表版本 2 的环境只需更新网关和随镜像发布的 Web 静态资源。无需为路径调整迁移数据库或重新发布业务服务。
先更新网关，再让客户端切换到新路径。检查 `GET /v1/catalog` 中 REST 接口的
`rest_submit_path`、`rest_status_path`、`rest_result_path`，并核对 `GET /v1/openapi.json` 的业务类型。
旧注册和取结果 URL 仍可使用。联调步骤见[REST 异步调用](../USER_GUIDE.md#rest-异步)。
同步和异步指南分别位于 `/api-docs/rest`、`/api-docs/rest/async`、`/api-docs/grpc`、`/api-docs/grpc/async`。

#### Hook 教程与示例

网关的 Web 构建阶段从仓库根目录的 `docs/` 和 `pyscripts_hook/pyproject.toml` 读取教程、示例及 SDK 版本。
和其他 Web 静态资源一起发布，无需数据库迁移、额外服务、CodeConfig 字段或重启 Ray。
独立构建 Web 时请保留上述目录的相对位置。反向代理需转发 `/api-docs/` 下的子路径和 `/assets/examples/`。
内容公开可读，示例只使用占位变量。部署后用未登录浏览器刷新 `/api-docs/hook/config`，
再从 `/api-docs/hook/examples` 下载并解压 hello-world.zip，核对根目录中的 pyproject.toml 和 tests/test_main.py。

#### 异步任务兼容回退

- 保留数据库和保护触发器。将新版镜像的 Uvicorn 应用入口改为 `pyscripts.rollback:app`，保留监听地址、端口和单进程参数。它拒绝新任务 ID，保留原 ID 补交、查询、取结果及清理。同步 REST 恢复原字段集合。只需严格旧响应时也可设置 `PYSCRIPTS_SYNC_REST_TASK_ID=false`。
- 旧同步镜像无法提供任务查询和清理。等在途任务和人工核查结束、结果及去重期满并处理遗留对象后，才切换到旧同步版本。恢复正常入口后注册遵循 CodeConfig。
- 验收时验证重复注册、跨协议读取、输出截断及私有 S3 写入和删除。将 `PYSCRIPTS_TEST_POSTGRES_URL` 指向独立测试空库，执行 `uv run pytest tests/test_tasks.py tests/test_task_upgrade.py`。

### 启用多配置类

从单配置版本升级时只需更新网关镜像。无需改动服务的历史值、数据库结构、CodeConfig 或 Ray 基础镜像。单类服务沿用原来的配置协议和字段键。多类服务使用 `pyscripts-hook>=0.2.3,<0.3`，请在网关升级后发布。多配置初版使用 v14 IO Actor，旧 Actor 停止接收新请求并在没有运行或预留调用后回收。已发布的单类服务即使锁定 `pyscripts-hook==0.2.2`，也可以在接口兼容时恢复历史发布和切换可用环境。新发布仍会严格校验项目依赖。

若要回退到只支持单类的网关，先恢复单类或无配置的服务发布版本并排空多类调用。

### 启用跨服务调用

升级前执行 `pyscripts-db --init`，为已有数据库增加 `service_call_grants` 和 `invocation_executions.service_calls`。等待在途请求完成后，用包含管理端与 SDK 0.2.3 的新网关镜像重启单副本网关。网关通过 Ray Job 上传运行时代码。V14 IO Actor 支持接口级超时及两种配置快照，首次使用运行环境时按需创建，并排空较早版本的 Actor。若脚本依赖精确固定了较旧的 SDK，重新发布前请更新版本约束。

无需新增端口或独立服务。每个网关 Ray Job 按需创建一个调度 Actor，统一管理入口和跨服务调用的 IO 租约与 Compute 队列。网关在发布、配置变更、停启和授权更新后推送路由，默认每 5 秒刷新，最长刷新间隔为 10 秒。连续 30 秒未成功更新时，调度器拒绝新的跨服务调用。管理端保存授权若提示路由更新待确认，请检查 Ray 连接和网关日志。使用对象存储时，预签名链接有效期应覆盖最长调用时间以及路由刷新间隔。

同一环境中的父子 IO 调用会分别占用并发槽位，请预留子调用容量。部署面向可信的脚本和 Ray 集群。端点授权约束正常 SDK 调用，无法隔离任意 Python 代码或直接访问 Ray 的用户。网关或调度 Actor 故障可能使在途调用缺少最终明细，不会自动重放业务请求。升级后按 [跨服务示例](../USER_GUIDE.md#跨服务调用) 验证授权、撤权与子调用关系。

## 7. 更新和排障

镜像或部署清单变更后重新执行 `kubectl apply -k`。更新 CodeConfig 的远程字段后，重启网关以读取新快照。
修改配置中心地址或轮换应用 Token 时，先更新 `pyscripts-codeconfig` Secret，再执行相同的重启命令。

```bash
kubectl -n pyscripts rollout restart deployment/pyscripts
kubectl -n pyscripts rollout status deployment/pyscripts --timeout=900s
```

从旧版本升级时，先启用全部需要的远程字段，创建新 Secret，使用新版网关镜像并应用清单。
验证新 Pod 就绪且不再有旧 Pod 引用后，再清理旧的 `pyscripts-config-*` Secret。保留 `pyscripts-ray`。

从旧配置迁移后，旧的 `pyscripts-runtime-*` ConfigMap 已不再使用，可确认无引用后清理。
不要切换 profile 时同时保留另一套入口；从 LAN 改 TLS 时同名 Service 会恢复 ClusterIP。

```bash
kubectl -n pyscripts get raycluster,pods,svc,ingress
kubectl -n pyscripts describe deployment pyscripts
kubectl -n pyscripts logs deployment/pyscripts -c wait-for-ray
kubectl -n pyscripts logs deployment/pyscripts -c pyscripts --tail=200
kubectl -n pyscripts get events --sort-by=.metadata.creationTimestamp
```

| 现象 | 检查 |
| --- | --- |
| CodeConfig 读取失败 | 核对应用 Token 所属配置、启用状态、DNS 和 CA。确认网关及启动检查容器都能访问配置服务 |
| ImagePullBackOff | 镜像/tag、仓库认证、节点下载网络 |
| CreateContainerConfigError | 确认同命名空间存在 `pyscripts-codeconfig`，包含 `CONFIG_BASE_URL` 和 `CONFIG_TOKEN` 两个键 |
| Init 卡住 | Ray Head/Worker Ready、认证 Secret、Ray 版本、资源不足 |
| 网关启动或 readiness 失败 | PostgreSQL 地址、账号权限、数据库已存在 |
| Ray Worker Pending | 节点可分配资源、Head 所在节点剩余预算、扩容上限 |
| 环境验证失败 | Worker 到 PyPI 的连接、依赖与 Python 版本 |
| Artifact 下载失败 | Worker 到 S3 API 的连接、Bucket、签名和证书 |
| REST/gRPC 401 | 业务 API Token 是否有效 |
| TLS gRPC 失败 | 域名/证书、客户端 TLS、Traefik 上游 h2c 配置 |

升级 Ray、认证或 Head 配置需维护窗口：排空业务，停网关，暂停 RayCluster，
待 Ray Pod 全部退出后应用配置，再恢复 Ray 和网关。Head 重启会丢失内存中的 Actor/任务状态。
首次从旧部署迁移时删除遗留 Ray 外部入口
`kubectl -n pyscripts delete service pyscripts-ray-client-lan --ignore-not-found`；
新部署没有这个 Service。

## 8. 原生测试和开发

```bash
uv sync --locked --dev
uv run --no-sync pytest
bun install --cwd ui --frozen-lockfile
bun run --cwd ui build
```

测试直接运行 Python，包含真正的本地 Ray Actor/Compute，以及独立 Uvicorn 进程的
HTTP、Web UI、管理员登录和 gRPC 监听验收。另有 token 认证的原生 Ray 服务测试，
确认缺少/错误 token 被拒绝，正确 token 与自动认证请求通过；不使用容器运行测试。

自动化测试自带模拟配置服务，无需真实 Token。手工调试时在开发环境的 CodeConfig 中配置测试数据库和 S3，
启用 `PYSCRIPTS_RAY_ADDRESS=local`、`PYSCRIPTS_RAY_USE_LABEL_SELECTOR=false`。
按[注入环境变量](#注入环境变量)设置好两项启动变量，再执行以下命令。

```bash
uv run pyscripts-db --init
uv run uvicorn pyscripts.api:app --host 127.0.0.1 --port 8000 --workers 1
```

原生远程调试需要时临时用 `kubectl port-forward` 暴露 Ray Client 到本机环回地址，
并在 Python 启动前导出 `RAY_AUTH_MODE=token` 和从 Secret 取得的 token。
日常测试无需依赖远程集群。

## 本轮交付验证（2026-10-10）

- 后端原生测试 138 项通过，包含独立网关进程和带认证的本地 Ray。
- Ray 认证检查覆盖缺失/错误 token 拒绝、正确 token 放行，以及网关实际
  `connect_ray()` 的包上传和远程任务执行（返回 42）。
- Web UI 类型检查及生产构建通过；Python 依赖锁一致性检查通过。
- internal、lan、tls 三套配置均实际执行 Kustomize 渲染，通过 Kubernetes 1.34
  和 KubeRay 1.7.0 CRD 结构校验，并检查镜像、Secret/ConfigMap 引用和对外端口。
- 验证运行配置和凭据变更会改变 Pod 模板，触发网关更新。
- 已使用 Podman 完成完整 Dockerfile 构建，镜像为 linux/amd64、非 root 用户，
  镜像配置中未保存构建代理变量。
- 已推送 `192.168.0.11:15000/pyscripts/gateway:0.1.0`，并从仓库按以下摘要成功拉取确认：
  `sha256:461e796770b40b8e54ac4a84c3cdb0ab6425c7f9fd06f0b3ee7b349c5df871ab`。

本轮按要求没有部署到真实集群；上线时仍需配置节点仓库证书及拉取凭据、
实际 PostgreSQL/S3 凭据，并按第 6 节完成业务验收。

## 历史版本验证（2026-10-14，原配置方式已停用）

- 原生与 K8s 模板包含同一组 67 个配置键，仅环境相关默认值不同。
- 后端原生测试 138 项通过。
- base、lan、tls 分别渲染 10、10、12 个资源，通过 Kubernetes 1.34 和 KubeRay CRD 结构校验。
- 验证完整 `.env` 经 Secret 挂载后与原生读取结果一致，包含带空格/特殊字符的引号密码和 JSON 数组。
- 验证应用与 initContainer 共用 `.env`，修改文件会改变 Secret 卷引用并触发 Pod 更新。
- 新镜像 `192.168.0.11:15000/pyscripts/gateway:0.1.1` 已构建、推送并按摘要拉取确认：
  `sha256:d6fe7ca2d982539150f5d48dab9b0f49f320365f54f1885ca20dce21d1acf272`。

以上记录对应历史镜像 0.1.1。当前版本按第 3 节配置 CodeConfig。
