# 两个服务，一次跨服务调用

1. 分别进入 math-core 和 order-api，按各自 README 运行本地测试。每个子目录单独作为 Git 仓库根目录，使用不同的虚拟环境。
2. 先发布 math-core，再发布 order-api。使用 API Token 向 `POST /v1/services/order-api/total` 提交 `{"a":1,"b":2}`。首次未授权时业务应失败，核对 PERMISSION_DENIED。
3. 在 math-core 的「概览 → 跨服务调用」为 add 授予 order-api 权限，保存。再次提交，预期 SUCCEEDED、result 为 3。
4. 在最近调用中查看下游记录，撤销授权，验证新请求再次失败。
