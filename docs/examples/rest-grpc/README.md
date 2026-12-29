# REST 与 gRPC 共用结构

在本目录使用 Python 3.12。将 `HOOK_INDEX` 设为提供 pyscripts-hook 的包源 simple 地址。使用受信任的包源和本机凭据管理工具。

```bash
uv venv --python 3.12
source .venv/bin/activate
uv pip install --index "$HOOK_INDEX" -r pyproject.toml pytest
python -m pytest -q tests
```

发布时请将本目录的源码、测试和 pyproject.toml 放在一个 Git 仓库的根目录。忽略虚拟环境、缓存和凭据。将 runtime 改为已有的活动环境标签，在控制台注册 `rest-grpc` 并同步发布。

向 `POST /v1/services/rest-grpc/summarize` 发送 `{"items":[{"sku":"tea","quantity":2}]}`，携带 Bearer Token。预期 `result` 为 `{"skus":["tea"],"units":2}`。

在 `/api-docs/grpc` 选中同一服务和接口，下载服务契约，按页面的完整方法名调用。gRPC request 的 items 是 repeated message，response 上直接读取 skus 与 units，通过 execution 检查执行状态。

## 运行 gRPC 客户端

下载 /api-docs/grpc/async 中 rest-grpc 服务的任务 Proto 包，命名为 `contract.zip` 放在本目录。包内包含同步业务定义。使用可信内网的明文连接，将 GRPC_TARGET 设为 gRPC 主机与端口，将 PYSCRIPTS_API_TOKEN 设为调用凭据。

```bash
uv pip install grpcio grpcio-tools
mkdir generated
python -m zipfile -e contract.zip generated
cd generated
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. $(find . -name '*.proto')
PYTHONPATH=. python ../grpc_client.py
```

预期输出 `['tea'] 2`。生成目录包含服务 UUID 和契约主版本。切换服务或更新契约时，请在新目录重新生成。
