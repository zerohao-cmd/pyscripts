# 完整示例

七个 ZIP 都包含中文 README、项目描述、可发布的 Python 源码和 pytest 测试。按 [本地测试步骤](/api-docs/hook/testing) 运行，通过后再替换项目中的环境标签并发布。调用前设置网关根地址 BASE_URL 和调用凭据 PYSCRIPTS_API_TOKEN。

## 加法入门

[下载 hello-world.zip](/assets/examples/hello-world.zip)

从 `add(1, 2)` 开始。同步请求 `POST /v1/services/hello-world/add`，发送 `{"a":1,"b":2}`，检查 `result` 为 3。项目目录和首次发布流程见 [快速开始](/api-docs/hook)。

## REST 与 gRPC

[下载 rest-grpc.zip](/assets/examples/rest-grpc.zip)

同一份订单数据通过两种协议提交。发布服务名使用 `rest-grpc`。先调用 REST，检查返回对象中 `skus` 为 `["tea"]`、`units` 为 2。

```bash
curl -fsS "$BASE_URL/v1/services/rest-grpc/summarize" \
  -H "Authorization: Bearer $PYSCRIPTS_API_TOKEN" \
  -H 'Content-Type: application/json' \
  --data '{"items":[{"sku":"tea","quantity":2}]}'
```

再进入 [当前服务的任务契约](/api-docs/grpc/async?service=rest-grpc&endpoint=summarize)，确认已选中 rest-grpc。下载任务 Proto 包，该包也包含同步业务定义。把它保存为项目目录下的 `contract.zip`，将 `GRPC_TARGET` 设为内网 gRPC 的 `主机:端口`。仅在可信内网使用示例的明文连接。

```bash
uv pip install grpcio grpcio-tools
mkdir generated
python -m zipfile -e contract.zip generated
cd generated
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. $(find . -name '*.proto')
PYTHONPATH=. python ../grpc_client.py
```

客户端从当前目录查找刚生成的包，预期打印 `['tea'] 2`。更新契约时重新使用干净目录。

[grpc_client.py](../examples/rest-grpc/grpc_client.py "python")

## 多组配置

[下载 multi-config.zip](/assets/examples/multi-config.zip)

为 `Product` 和 `Delivery` 分别设置 cents。商品名 tea、单价 300、运费 0 时，`quote` 接收 `{"quantity":2}` 返回 `"tea 600"`。尝试 [热更新与回滚](/api-docs/hook/config)。

## 同服务计算

[下载 internal-call.zip](/assets/examples/internal-call.zip)

`main.py` 与 `compute.py` 分别声明 IO 和 Compute。向 `sum_squares` 提交 `{"a":3,"b":4}`，检查结果为 25。比较 [本地和平台调度](/api-docs/hook/remote-call)。

## 跨服务授权

[下载 service-call.zip](/assets/examples/service-call.zip)

解压后把两个子目录分别作为 Git 仓库根目录。按 [授权流程](/api-docs/hook/service-call) 发布 math-core 与 order-api。调用 `order-api.total` 时传入 `{"a":1,"b":2}`，验证拒绝访问、成功返回 3、撤权后再次拒绝。

## 订单清洗流水线

[下载 etl-pipeline.zip](/assets/examples/etl-pipeline.zip)

将 `Rules.minimum` 设为 2。入口从请求读取订单，Compute 过滤空 SKU 与数量不足的行，返回汇总并输出接受行数，无需真实数据库或外部写入。

[main.py](../examples/etl-pipeline/main.py "python")

先为本批次生成一次 UUID，并保存到批次记录。断线时从记录恢复 `TASK_ID`，不要再次生成。

```bash
export TASK_ID="$(python -c 'import uuid; print(uuid.uuid4())')"
echo "$TASK_ID"
```

```bash
URL="$BASE_URL/v1/services/etl-pipeline/run/$TASK_ID"
curl -fsS -X PUT "$URL" \
  -H "Authorization: Bearer $PYSCRIPTS_API_TOKEN" \
  -H 'Content-Type: application/json' \
  --data '{"rows":[{"sku":"tea","units":3},{"sku":"cup","units":1}]}'
curl -fsS -H "Authorization: Bearer $PYSCRIPTS_API_TOKEN" "$BASE_URL/v1/tasks/$TASK_ID"
```

状态为 SUCCEEDED 且 REST 结果可用后执行下列命令。预期 `accepted` 和 `rejected` 各 1，`units` 为 3。轮询与错误处理见 [REST 异步](/api-docs/rest/async?service=etl-pipeline&endpoint=run)。

```bash
curl -fsS -H "Authorization: Bearer $PYSCRIPTS_API_TOKEN" "$URL/result"
```

## Arrow 表处理

[下载 arrow-table.zip](/assets/examples/arrow-table.zip)

运行环境需要 `pyarrow>=19`。发布后运行 `python client.py`，输入 `[1, None, -2, 3]` 得到 `[1, 3]`。本地测试还会检查空表在 IPC 往返时保留 Schema。

[client.py](../examples/arrow-table/client.py "python")
