# 两组独立的价格配置

在本目录使用 Python 3.12。将 `HOOK_INDEX` 设为提供 pyscripts-hook 的包源 simple 地址。使用受信任的包源和本机凭据管理工具。

```bash
uv venv --python 3.12
source .venv/bin/activate
uv pip install --index "$HOOK_INDEX" -r pyproject.toml pytest
python -m pytest -q tests
```

发布时请将本目录的源码、测试和 pyproject.toml 放在一个 Git 仓库的根目录。忽略虚拟环境、缓存和凭据。将 runtime 改为已有的活动环境标签，在控制台注册 `multi-config` 并同步发布。

发布历史中打开待配置的版本，设置 Product.label 为 tea、Product.cents 为 300、Delivery.cents 为 0，保存并激活。向 `quote` 传入 `{"quantity":2}`，预期 `"tea 600"`。修改运费为 50 后，新请求返回 `"tea 650"`。
