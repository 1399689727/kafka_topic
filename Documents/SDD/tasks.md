# 后续事项

## 已完成

- CLI、应用用例、领域数据、adapter 和共享工具已按职责分层。
- Kafka Admin 与 reassignment I/O 由 CLI 入口注入；topic 数据模型不依赖基础设施。
- 原有 topic、broker、RF 和 consumer group 命令逻辑保留，重试、输入校验、稳定排序及 10 分钟 verify 上限沿用。

## 待处理

1. **迁移后本地验证**：目录改动后尚未运行 `go test ./...` 或构建。
2. **集群验收**：尚未验证 Kafka 版本、TLS/SASL 配置或实际 reassignment 脚本；未连接 Kafka/ZooKeeper。
3. **查询格式化错误**：`internal/app/topics/topics.go` 的 `GetPrint` 忽略 JSON 格式化错误，应改为返回错误。
4. **Kafka SDK 边界**：应用直接使用 `sarama.ClusterAdmin` 方法；若要严格满足依赖反转，需由 app 定义窄接口并在 adapter 内完成 Sarama 类型转换。

本文仅记录静态代码状态。集群操作须在适用的测试环境单独验收。
