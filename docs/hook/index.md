# 快速开始

从两个整数相加开始。你会写出一个可以本地测试的 Python 函数，把它发布为服务，再通过 REST 或 gRPC 得到结果 3。

[下载 Hello World 项目 · ZIP](/assets/examples/hello-world.zip)　[浏览全部示例](/api-docs/hook/examples)

## 准备开发环境

使用 Python 3.12 和 uv。解压后进入能看到 `pyproject.toml` 的目录。在终端将 `HOOK_INDEX` 设为组织提供的 Python 包源地址，通常以 `/+simple/` 结尾。包名是 `pyscripts-hook`，导入名是 `sc_hook`。以下命令适用于 Bash。

```bash
uv venv --python 3.12
source .venv/bin/activate
uv pip install --index "$HOOK_INDEX" "pyscripts-hook>=0.2.3,<0.3" pytest
python -c "from sc_hook import SDK_VERSION; print(SDK_VERSION)"
```

如果已在本机配置默认包源，可以省略 `--index "$HOOK_INDEX"`。遇到无法找到版本时，先核对包源中是否已有 [兼容版本](/api-docs/reference/compatibility)。不要把包源凭据提交到业务仓库。

## 编写第一个 Hook

把接口定义放在仓库根目录的 `main.py`。`Int64` 为两个参数和返回值声明有符号 64 位整数。`IOType.Rest` 和 `IOType.Grpc` 让同一函数通过两种协议对外提供服务。

[main.py](../examples/hello-world/main.py "python")

在仓库根目录声明入口。这里的 `default` 是运行环境的标签，发布前替换为控制台中已激活的标签。

[pyproject.toml](../examples/hello-world/pyproject.toml "toml")

## 在本地得到 3

```bash
python -c "from main import add; print(add(1, 2))"
python -m pytest -q tests
```

第一条命令应输出 `3`。第二条运行下载包中的测试，包含负数相加的边界情况。自己从空目录开始时，可以把下面的文件放到 `tests` 下。

[test_main.py](../examples/hello-world/tests/test_main.py "python")

## 发布到平台

```flow
Git 仓库 → 环境校验 → 发现 Hook → 生成契约 → 激活版本
```

1. 提交 `main.py`、`pyproject.toml` 和测试到平台可读取的 Git 仓库。排除虚拟环境、缓存与凭据。
2. 在管理控制台确认运行环境的 Python 和依赖，进入「服务 → 注册服务」。名称填 `hello-world`，使用 HTTP 或 HTTPS Git 地址，选择跟踪分支和手动发布。
3. 打开服务，点击「同步并发布」并确认。发布后在「概览」确认服务运行中，当前版本列出了 `add`、REST 和 gRPC。若仍为 READY，先检查发布历史中的配置或激活提示。
4. 在控制台创建 API Token。把网关根地址和 Token 分别存入调用终端的 `BASE_URL` 和 `PYSCRIPTS_API_TOKEN` 环境变量。根地址末尾不带斜线。

## 发起第一次请求

```bash
curl -fsS "$BASE_URL/v1/services/hello-world/add" \
  -H "Authorization: Bearer $PYSCRIPTS_API_TOKEN" \
  -H 'Content-Type: application/json' \
  --data '{"a":1,"b":2}'
```

确认响应中的 `status` 为 `SUCCEEDED`、`result` 为 `3`。用 `request_id` 在「最近调用」核对执行版本。HTTP 200 时也要检查业务状态。

用 gRPC 时，进入 [hello-world 的同步 RPC](/api-docs/grpc?service=hello-world&endpoint=add)，下载当前服务的 Proto，构造 `AddRequest(a=1, b=2)`，在 metadata 中携带 Bearer Token，调用 `Add`。检查 `response.execution.status` 为成功枚举，再读取 `response.result`。完整客户端见 [REST 与 gRPC 示例](/api-docs/hook/examples#section-2)。

需要断线后查询时，可以用相同参数 [注册 REST 任务](/api-docs/rest/async?service=hello-world&endpoint=add) 或 [注册 gRPC 任务](/api-docs/grpc/async?service=hello-world&endpoint=add)。两种方式都不用改写 `add`。
