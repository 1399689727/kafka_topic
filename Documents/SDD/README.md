# Kafka Topic Manager：SDD 文档

本文档集描述当前代码结构、命令行为和未完成的验证，不把静态审阅结果当作集群验收。

## 文档

- [系统规格](specs/system-baseline.md)：命令与运行行为。
- [技术设计](design.md)：目录职责和依赖边界。
- [后续事项](tasks.md)：已知限制和待完成验证。
- [构建说明](../build.md)：本地构建命令。
- [项目约定](constitution.md)：后续需求和实现约束。
- [架构约定](architecture.md)：分层原则、Go 包组织方式和审阅清单。
- [Go 项目通用开发规范](../go/go-project-standard.md)：供本仓库和其他 Go 项目复用的编码、错误、I/O、测试和交付标准。

## 基线

| 项目 | 当前值 |
|---|---|
| Go | 1.19 |
| 主要依赖 | Sarama、Kingpin、Logrus |
| 入口 | `cmd/kafka-topic` |
| 目录边界 | `internal/app`、`internal/domain`、`internal/adapters`、`internal/platform` |
| Go 源文件 | 36 个；CodeGraph 索引状态未在本次确认 |
| 验证 | 2026-12-08 本地测试、静态检查结果见 `tasks.md`；未连接 Kafka/ZooKeeper |
