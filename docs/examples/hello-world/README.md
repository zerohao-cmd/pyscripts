# 第一个加法接口

在本目录使用 Python 3.12。将 `HOOK_INDEX` 设为提供 pyscripts-hook 的包源 simple 地址。使用受信任的包源和本机凭据管理工具。

```bash
uv venv --python 3.12
source .venv/bin/activate
uv pip install --index "$HOOK_INDEX" -r pyproject.toml pytest
python -m pytest -q tests
```

发布时请将本目录的源码、测试和 pyproject.toml 放在一个 Git 仓库的根目录。忽略虚拟环境、缓存和凭据。将 runtime 改为已有的活动环境标签，在控制台注册 `hello-world` 并同步发布。

在可信终端预先设置网关地址 `BASE_URL` 和调用凭据 `PYSCRIPTS_API_TOKEN`。

```bash
curl -fsS "$BASE_URL/v1/services/hello-world/add" \
  -H "Authorization: Bearer $PYSCRIPTS_API_TOKEN" \
  -H 'Content-Type: application/json' -d '{"a":1,"b":2}'
```

检查 `status` 为 `SUCCEEDED` 且 `result` 为 `3`。gRPC 调用可在网关的 `/api-docs/grpc` 下载该服务的契约。
