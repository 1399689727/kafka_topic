# 系统规格：当前实现

## 范围

Kafka 命令行工具，用于查询 topics、brokers、consumer groups，并管理 topic 属性及副本迁移。不负责部署 Kafka 或处理消息。

## 命令

| 命令 | 参数 | 行为 |
|---|---|---|
| `query_brokers` | `<kafka_servers>` | 查询 broker ID、rack 和地址。 |
| `query_topics` | `<kafka_servers> <topics>` | 查询匹配 topic 概要。 |
| `desc_topics` | `<kafka_servers> <topics>` | 查询 topic 及 partition 元数据。 |
| `create_topics` | `<kafka_servers> <topics> [num_partition] [replica_factor] [--run]` | 创建精确名称；分区和副本默认均为 3。 |
| `drop_topics` | `<kafka_servers> <topics> [--run]` | 删除精确名称。 |
| `modify_topics_attr` | `<kafka_servers> <topics> <partition:N\|retention_ms:N> [--run]` | 增加 partition 或设置 `retention.ms`。 |
| `rebalance_topic_replicas_after_broker_addition` | `<kafka_servers> <zookeeper_servers> <topics> [--run]` | 新增 broker 后重平衡所选 topic 的副本，保持原 RF。 |
| `repair_topic_replicas_for_broker_removal` | `<kafka_servers> <zookeeper_servers> <broker_ids_to_remove> [--run]` | 移除 broker 前修复受影响 topic 的副本，保持原 RF。 |
| `adjust_topics_rf` | `<kafka_servers> <zookeeper_servers> <topics> rf:N [--run]` | 按目标值修改副本数；目标 RF 至少为 2。 |
| `query_cg` / `desc_cg` | `<kafka_servers> <groups>` | 查询 consumer group 状态；详情命令增加成员信息。 |

地址列表、topic 和 group 名称以逗号分隔。匹配输入支持精确名称与 `*` 通配；创建、删除和属性修改只接受精确 topic 名称。

## 运行行为

- `--run` 默认为 false。Topic 命令只读取并展示目标；broker/RF 命令仍生成计划文件，但不执行 `--execute`。
- broker/RF 计划文件默认为当前目录的 `topic_<topic>.json` 和 `topic_new_<topic>.json`，可用 `KAFKA_REASSIGN_PLAN_DIR` 改目录；同名文件会覆盖。
- reassignment 默认脚本为 `./kafka-reassign-partitions.sh`，可用 `KAFKA_REASSIGN_SCRIPT` 改路径。Verify 每 5 秒轮询，最多 10 分钟。
- Kafka server 地址通过 Sarama Admin 访问。支持可选 TLS 与 SASL PLAIN 环境配置；只读远程查询的临时故障等待 3 秒重试一次，Kafka 非只读操作和本地文件操作不重试。
- topic、consumer group 和 broker 应用用例分别通过 `TopicAdmin`、`ConsumerGroupAdmin`、`BrokerAdmin` 端口访问 Kafka，Sarama 转换由 `kafkaclient` adapter 负责；查询结果及 reassignment 摘要通过输出端口展示。
- RF 缩容保留现有副本顺序；扩容按 broker ID 稳定选择目标 broker。

## 运行环境与限制

- Go 1.19；依赖 Sarama、Kingpin、Logrus。
- broker/RF 命令需要 ZooKeeper 地址及兼容的 Kafka reassignment 脚本。
- 目录迁移后的本地测试/构建尚未执行。Kafka 版本、TLS/SASL 实际配置和脚本兼容性尚未在集群验收。
