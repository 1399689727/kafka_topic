# Kafka Topic Manager

Go 1.17 命令行工具，用于查询和管理 Kafka topics、brokers、consumer groups 与 reassignment。topic 变更以及 broker/RF 迁移默认不执行；只有显式传入 `--run` 才会执行变更。Broker/RF 预演会生成计划 JSON 文件。

Linux 构建方式见 [构建说明](Documents/build.md)。当前命令入口位于 `cmd/kafka-topic`，项目内部 Go 包位于 `internal/`。

## 命令

```sh
# 查询 brokers
./kafka_topics query_brokers <kafka_servers>

# 查询 topic 概要或详情
./kafka_topics query_topics <kafka_servers> 'topic-a,topic-b'
./kafka_topics query_topics <kafka_servers> '*'
./kafka_topics desc_topics <kafka_servers> 'topic-a'

# 创建、删除 topic；修改分区数或 retention.ms
./kafka_topics create_topics <kafka_servers> 'topic-a,topic-b' [--run]
./kafka_topics drop_topics <kafka_servers> 'topic-a,topic-b' [--run]
./kafka_topics modify_topics_attr <kafka_servers> 'topic-a' 'partition:12' [--run]
./kafka_topics modify_topics_attr <kafka_servers> 'topic-a' 'retention_ms:86400000' [--run]

# 新增 broker 后重平衡 topic 副本，保持原 RF
./kafka_topics rebalance_topic_replicas_after_broker_addition <kafka_servers> <zookeeper_servers> '*' [--run]
# 移除 broker 前修复受影响 topic 副本，保持原 RF
./kafka_topics repair_topic_replicas_for_broker_removal <kafka_servers> <zookeeper_servers> '2,3' [--run]

# 按目标值修改 topic 的副本因子
./kafka_topics adjust_topics_rf <kafka_servers> <zookeeper_servers> '*' 'rf:3' [--run]

# 查询 consumer groups 与详情
./kafka_topics query_cg <kafka_servers> '*'
./kafka_topics desc_cg <kafka_servers> 'group-a'
```

`kafka_servers` 是逗号分隔的 Kafka bootstrap 地址。匹配输入支持逗号分隔的精确名称，单独使用 `*` 可匹配全部；创建、删除和 topic 属性修改只接受精确名称。创建 topic 的分区数、副本数默认均为 3。

## Reassignment 配置

- 默认脚本：进程当前目录下的 `./kafka-reassign-partitions.sh`。
- 可通过 `KAFKA_REASSIGN_SCRIPT` 指定脚本路径。
- 计划文件默认为当前目录中的 `topic_<topic>.json` 和 `topic_new_<topic>.json`；可通过 `KAFKA_REASSIGN_PLAN_DIR` 指定目录，同名文件会覆盖。
- verify 每 5 秒轮询，最长 10 分钟，超时返回错误。

Kafka 客户端支持可选 TLS 配置，以及 SASL PLAIN 认证：`KAFKA_TLS_ENABLED`、`KAFKA_TLS_CA_FILE`、`KAFKA_TLS_CERT_FILE`、`KAFKA_TLS_KEY_FILE`、`KAFKA_TLS_SERVER_NAME`、`KAFKA_SASL_USERNAME`、`KAFKA_SASL_PASSWORD`、`KAFKA_SASL_MECHANISM`。密码不会输出到日志。

## 验证

```sh
GOCACHE=/private/tmp/go-build-kafka-topic go test ./...
```

本地测试不会连接真实 Kafka/ZooKeeper。实际版本兼容、认证参数和 reassignment 脚本应在测试集群验收。
