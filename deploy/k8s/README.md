# Kubernetes 配置示例

完整手动操作顺序见 [部署指南](../README.md)：节点镜像仓库配置、KubeRay 安装、
凭据填写、资源配置、Service/Ingress 选择和业务验收。
本目录提供可按实际环境修改的 YAML 与配置模板。

目标管理机无需 Git 或项目源码。可通过 SCP/SFTP 传输 `deploy` 目录，
保留 `base` 与 `overlays` 的相对路径；然后按指南逐项执行 kubectl/Helm 命令。
仅有 K3s 自带 CLI 时，将 kubectl 命令替换为 `sudo k3s kubectl`。

| 文件 | 配置内容 |
| --- | --- |
| `base/kustomization.yaml` | 应用资源引用及网关镜像地址 |
| `../CODECONFIG.md` | 平台字段、默认值与原生及集群环境的配置示例 |
| `base/control-plane.yaml` | 单实例 Gateway、CodeConfig Secret 引用、Ray 启动检查、资源限制和健康探针 |
| `base/raycluster.yaml` | Ray Head/Worker、Autoscaler、token 认证和只读 RBAC |
| `base/services.yaml` | REST/Web UI 与 gRPC Service |
| `base/network-policy.yaml` | Ray 入站网络规则 |
| `overlays/lan/kustomization.yaml` | 内网 NodePort 示例：30080、30551 |
| `overlays/tls/ingress.yaml` | K3s/Traefik TLS 入口示例：两个域名共享 443 |
| `overlays/tls/kustomization.yaml` | TLS 模式基础资源与 Ingress 引用 |

部署前先按[配置指南](../README.md#codeconfig)在 CodeConfig 中填写并启用平台字段，在 `pyscripts`
命名空间创建 `pyscripts-codeconfig` Secret，提供 `CONFIG_BASE_URL` 和 `CONFIG_TOKEN`。
网关与 Ray 启动检查容器从 Secret 注入这两个环境变量，启动时各读取一次远程配置。
修改远程值或更新 Secret 后需重启网关。Ray 认证 Token 继续由 KubeRay 单独注入。

管理端只支持 [Authentik 登录](../README.md#authentik-登录)。填写 `PYSCRIPTS_PUBLIC_BASE_URL`、
`PYSCRIPTS_OIDC_*` 和 `PYSCRIPTS_ADMIN_SESSION_SECRET` 后，在 Authentik 登记精确的回调地址。
内网 HTTP 入口保留 `PYSCRIPTS_ADMIN_COOKIE_SECURE=false`，HTTPS 入口自动启用 Secure。

网关镜像为 `192.168.0.11:15000/pyscripts/gateway:0.1.1`。
修改镜像地址、资源预算、Worker 上限、外部依赖和入口域名后再应用。
Ray Client、Dashboard、GCS 仅在集群内部访问。
