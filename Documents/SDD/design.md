# 技术设计

## 目录职责

```text
cmd/kafka-topic/                  参数解析、依赖组装、命令分派
internal/app/
  topics/                         topic 查询与变更用例
  reassignment/                   broker/RF 迁移编排与计划规则
  consumergroups/                 consumer group 查询
  ports/                          Kafka Admin 与 reassignment I/O 契约
internal/domain/topic/            topic、partition、broker 数据结构
internal/adapters/
  kafkaclient/                    Sarama 客户端配置
  reassignmentio/                  reassignment 脚本执行与计划文件操作
internal/platform/                匹配、重试、日志和终端 JSON
```

## 依赖关系

CLI 负责创建可响应中断信号的进程级 context，组装 `AdminFactory` 和 `TopicReassignmentIO`，并将它们传给应用用例。context 会贯穿 Kafka 客户端创建、应用重试和 reassignment 脚本执行。Reassignment 的脚本与文件 I/O 已通过端口隔离。Kafka Admin 尚未完全分层：`AdminFactory` 返回 `sarama.ClusterAdmin`，应用包直接调用 Sarama API；领域模型不依赖 Kafka 或文件系统。

## 关键行为

- broker 副本重平衡、修复和 RF 修改命令分别为 `rebalance_topic_replicas_after_broker_addition`、`repair_topic_replicas_for_broker_removal` 和 `adjust_topics_rf`。topic 写操作需 `--run` 才修改集群。
- broker/RF 预演会生成计划文件；默认目录是当前目录，文件名为 `topic_<topic>.json` 和 `topic_new_<topic>.json`，同名覆盖。
- reassignment 脚本用参数数组启动；verify 每 5 秒轮询，最长 10 分钟。
- RF 扩容按 broker ID 排序选取副本，检查 broker 数量及 `replicas`/`log_dirs` 长度。
- Sarama 客户端由 adapter 集中配置；远程操作失败后等待 3 秒重试一次；context 取消后不再启动重试或后续 topic 操作。Sarama Admin 单次调用依靠客户端超时结束。

## 验证范围

本次 V4 规范对齐变更已通过 Go 1.19 `go build ./...`、`gofmt` 和 `git diff --check`；未运行 Go 测试，也未连接 Kafka/ZooKeeper，因此没有单元测试或真实集群验收结果。
