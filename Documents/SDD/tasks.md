# 重构任务状态

本清单记录 SDD 重构后的代码实现和本地验证结果。代码审阅及单元测试不等于真实 Kafka/ZooKeeper 集群验收。

| # | 原问题 | 状态 | 当前实现与结果 |
|---|---|---|---|
| 1 | `--run` 的预期与预演副作用 | 已实现 | Topic 写操作只有 `--run=true` 才调用写 API。Broker/RF 预演仍会生成计划文件，保持旧行为；默认文件名不变，可通过环境变量配置目录。 |
| 2 | reassignment 文件覆盖、目录和保留策略 | 已实现（清理策略未定义） | 文件写入使用截断覆盖；默认目录为当前工作目录，`KAFKA_REASSIGN_PLAN_DIR` 可指定目录。无自动清理。 |
| 3 | Kafka 版本、ZooKeeper/Bootstrap 与脚本路径 | 部分实现 | Go 1.17/Sarama 保持不变；脚本支持 `KAFKA_REASSIGN_SCRIPT`。Kafka 版本兼容矩阵仍需部署方确认。 |
| 4 | 认证、TLS/SASL、超时和重试 | 已实现（环境适配待集成验收） | 集中客户端配置，支持可选 TLS/SASL 环境变量；连接/读写/Admin 有明确超时。远程调用首次失败等待 3 秒后重试一次。 |
| 5 | shell 拼接和 verify 无限轮询 | 已实现 | 外部命令使用参数数组与 `exec.CommandContext`；verify 每 5 秒轮询，总时限严格为 10 分钟，超时即返回错误。 |
| 6 | topic/group 输入及数值边界 | 已实现 | 共享匹配器将普通字符按字面匹配、支持 `*`；topic、broker、RF、partition、retention 和属性输入在连接或修改前校验。 |
| 7 | reassignment 输出固定行解析 | 已实现 | 从脚本输出提取 JSON 对象并反序列化；错误包含命令输出上下文，未知 verify 状态明确失败。 |
| 8 | 批量错误与幂等冲突 | 已实现 | Topic 批量操作按名称排序，逐项执行并汇总失败；已存在/不存在项按期望状态处理，不提前终止批次。 |
| 9 | consumer group 错误传播和空匹配 | 已实现 | 复用一个 Admin 实例；列表错误立即返回；无匹配时不请求详情；组和成员稳定排序。 |
| 10 | RF 策略、replicas 与 log_dirs | 已实现 | 缩容保留原顺序；扩容按 broker ID 排序确定选择；不足、元数据长度不一致或目标无效时返回错误。 |
| 11 | README 与 CLI 不一致 | 已更新 | README 示例使用 `main.go` 注册的命令名和参数顺序。 |
| 12 | 输出排序 | 已实现 | Topic/partition、group/member、broker 和计划结果在输出或写入前排序。 |
| 13 | 中文注释和自动化验证 | 已实现 | 重构涉及的 Go 源码和测试文件补充中文文件/函数说明；纯逻辑单元测试覆盖匹配、输入、RF 和 verify 状态。 |
| 14 | 集成环境验收 | 未执行 | 未连接 Kafka/ZooKeeper，未执行真实 topic/broker 变更或 shell reassignment。需在获批测试集群完成。 |

## 验证记录

- 本地验证：`GOCACHE=/private/tmp/go-build-kafka-topic go test ./...` 通过。
- 真实集群：未连接，未验证 Kafka 版本、TLS/SASL 环境变量和实际脚本版本。
- 重分配硬超时：`topic.ReassignmentTimeout` 为 10 分钟，并有单元测试覆盖。
- 文档核对日期：2026-12-03（Asia/Shanghai）。
