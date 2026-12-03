# Kafka Topic Manager SDD

## 文档用途

本目录以 Specification-Driven Development（SDD）的方式记录 `kafka_topic` 当前系统基线，供后续需求澄清、设计和实现评审使用。当前文档基于仓库代码与 `ReadMe.md` 的静态分析；它描述已观察到的行为，不代表所有行为都已在真实 Kafka 集群验证。

## 文档导航

- [项目约定与约束](constitution.md)：实现及后续需求应遵守的仓库约束和安全边界。
- [系统规格](specs/system-baseline.md)：目标用户、功能需求、命令接口、限制与验收条件。
- [技术设计](design.md)：模块划分、依赖关系、核心操作流程和数据结构。
- [差距与后续工作](tasks.md)：当前发现的风险、待澄清项和建议的实现顺序。
- [完整重构计划](refactor-plan.md)：重构范围、兼容原则、实施阶段、验收标准和工期估算。

## 当前基线

| 项目 | 当前情况 |
|---|---|
| 语言与版本 | Go；`go.mod` 声明 Go 1.17 |
| 主要依赖 | Shopify Sarama、Kingpin、Logrus |
| Kafka 管理接口 | Kafka Admin API；broker/topic reassignment 另调用 Kafka shell 脚本 |
| 操作模式 | topic/broker/RF 命令提供 `--run`；topic 默认不变更，broker/RF 默认生成计划文件但不执行 |
| CodeGraph | 已初始化；16 个文件、203 个节点、438 条关系（13 Go、3 XML） |
| 文档状态 | SDD 重构计划已实施；本地单元测试通过，真实集群验收未执行 |

## SDD 工作约定

新增或变更能力时，先更新对应规格中的场景和验收条件，再更新设计与任务清单，最后实施代码。规格应明确输入、预期输出、失败条件及是否会产生集群副作用。变更完成后，把本目录的“当前基线”与真实实现保持一致。
