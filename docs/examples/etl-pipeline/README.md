# 清洗并汇总订单

在本目录使用 Python 3.12。将 `HOOK_INDEX` 设为提供 pyscripts-hook 的包源 simple 地址。使用受信任的包源和本机凭据管理工具。

```bash
uv venv --python 3.12
source .venv/bin/activate
uv pip install --index "$HOOK_INDEX" -r pyproject.toml pytest
python -m pytest -q tests
```

发布时请将本目录的源码、测试和 pyproject.toml 放在一个 Git 仓库的根目录。忽略虚拟环境、缓存和凭据。将 runtime 改为已有的活动环境标签，在控制台注册 `etl-pipeline` 并同步发布。

设置 Rules.minimum 为 2。向 run 传入 `{"rows":[{"sku":"tea","units":3},{"sku":"cup","units":1}]}`。预期 accepted 和 rejected 都为 1，units 为 3。示例从请求读取数据，清洗后把汇总交给调用方，无外部写入。大批量可按批次拆分，使用异步任务，每个批次持久保存独立的 task_id。
