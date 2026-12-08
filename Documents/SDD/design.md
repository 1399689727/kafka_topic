# 技术设计

## 目录职责

```text
cmd/kafka-topic/                  参数解析、依赖组装、命令分派
internal/app/
  topics/                         topic 查询与变更用例
  reassignment/                   broker/RF 迁移编排与计划规则
  consumergroups/                 consumer group 查询
  ports/                          topic Admin 与 reassignment I/O 契约
internal/domain/topic/            topic、partition、broker 数据结构
internal/adapters/
  kafkaclient/                    Sarama 客户端配置
  topicoutput/                    topic 终端输出
  reassignmentio/                  reassignment 脚本执行与计划文件操作
internal/platform/                匹配、重试、日志和终端 JSON
```

## 依赖关系

CLI 负责创建可响应中断信号的进程级 context，组装 `BrokerAdminFactory`、`TopicAdminFactory`、`ConsumerGroupAdminFactory`、输出端口和 `TopicReassignmentIO`，并将它们传给应用用例。所有 Kafka 操作用 app 端口隔离 Sarama；broker 查询使用领域 `Broker` 数据，由 `kafkaclient` adapter 转换，列表与计划摘要由输出 adapter 展示。reassignment 的脚本与文件 I/O 也通过端口隔离。领域模型不依赖 Kafka 或文件系统。

## 关键行为

- broker 副本重平衡、修复和 RF 修改命令分别为 `rebalance_topic_replicas_after_broker_addition`、`repair_topic_replicas_for_broker_removal` 和 `adjust_topics_rf`。topic 写操作需 `--run` 才修改集群。
- broker/RF 预演会生成计划文件；默认目录是当前目录，文件名为 `topic_<topic>.json` 和 `topic_new_<topic>.json`，同名覆盖。
- reassignment 脚本用参数数组启动；verify 每 5 秒轮询，最长 10 分钟。execute 失败后可查询状态，但不会再次提交 execute。
- RF 扩容按 broker ID 排序选取副本，缩容保留现有副本前 N 项；计划检查 broker 数量及 `replicas`/`log_dirs` 长度。
- reassignment 入口先校验 Kafka/ZooKeeper 地址与命令参数，再建立管理客户端；`withAdmin` 统一负责关闭 Admin，broker 与 topic Admin 保留各自端口类型。
- Sarama 客户端由 adapter 集中配置；只读远程查询遇到临时故障时等待 3 秒重试一次，context 取消后停止。本地文件操作和非只读操作不重试。

## 验证范围

全项目规则整改后的本地验证结果见 `tasks.md`。未连接 Kafka/ZooKeeper，因此没有真实集群验收结果。
