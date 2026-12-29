# Arrow 表批处理

在本目录使用 Python 3.12。将 `HOOK_INDEX` 设为提供 pyscripts-hook 的包源 simple 地址。使用受信任的包源和本机凭据管理工具。

```bash
uv venv --python 3.12
source .venv/bin/activate
uv pip install --index "$HOOK_INDEX" -r pyproject.toml pytest
python -m pytest -q tests
```

发布时请将本目录的源码、测试和 pyproject.toml 放在一个 Git 仓库的根目录。忽略虚拟环境、缓存和凭据。将 runtime 改为已有的活动环境标签，在控制台注册 `arrow-table` 并同步发布。

环境中需锁定 pyarrow>=19。在可信终端设置 BASE_URL 和 PYSCRIPTS_API_TOKEN 后运行 `python client.py`，预期 `{'value': [1, 3]}`。输入表需要数值列 value，过滤掉空值和非正数，保留其他列。
