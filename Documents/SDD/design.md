# 技术设计：当前实现

## 1. 组件关系

CodeGraph 当前索引了 16 个文件（13 个 Go 源文件、3 个 IDE XML 文件），包含 203 个节点和 438 条关系。源码结构如下：

```text
main.go
├── topics/          topic 查询和管理
├── topics_reassign/ broker 迁移与 RF 编排
│   └── topic/       reassignment 计划和执行
├── cg/              consumer group 查询
├── logger/          日志
└── prettyjson/      JSON 终端格式化
test02/              独立的小型示例入口
```

索引数据位于仓库根目录的 `.codegraph/`，可用 `codegraph status` 查看索引统计，用 `codegraph explore "<问题或符号>"` 查询实现与调用关系。

```text
main.go（Kingpin 参数解析与命令分派）
 ├── topics（topic 查询、创建、删除、属性修改）
 ├── topics_reassign（broker 查询、broker 变更/RF 计划编排）
 │    └── topic（partition reassignment 计划与脚本执行）
 ├── cg（consumer group 查询与详情）
 └── logger / prettyjson（日志和终端 JSON 输出）
```

## 2. 主要模块

- `main.go`：注册 Kingpin 命令和参数，设置日志级别，调用领域包函数；将返回错误写入日志后退出。
- `topics/topics.go`：通过 Sarama 拉取 topics 与分区元数据；提供概要/详情输出和基于 `*` 的匹配。
- `topics/op.go`：用 `OpTopicsInterface` 与 `Run` 统一执行前分析和 `--run` 判断；具体实现创建、删除和修改操作。
- `topics_reassign/broker.go`：读取 broker 元数据；定义 broker 操作流程，串联 broker 分析、topic 筛选和逐 topic 操作。
- `topics_reassign/add.go`：增加 broker 场景使用全部 broker 作为目标；删除 broker 场景计算保留 broker 并筛选受影响 topic。
- `topics_reassign/rf.go`：筛选 RF 不同于目标值的 topics，并创建 `OperateTopicRF` 操作对象。
- `topic/rs_broker.go`：将旧计划、目标计划写入 JSON；调用 Kafka reassignment 脚本，并轮询 `--verify` 输出。
- `topic/rs_rf.go`：在旧 reassignment 计划基础上截断 replicas 或从可用 broker 中随机挑选新副本。
- `cg/cg.go`：列出 consumer groups、匹配输入、查询状态和成员信息。
- `logger/logger.go`、`prettyjson/prettyjson.go`：封装日志级别输出和 JSON 格式化。

## 3. Topic 管理流程

1. 命令入口解析 Kafka 地址、topic 输入、属性和 `--run`。
2. 建立 Sarama ClusterAdmin。
3. 查询 topics 与分区元数据。
4. 根据命令策略做精确匹配（创建/删除/属性修改）或 `*` 模糊匹配（查询）。
5. 先打印匹配到的现状。
6. 仅 `--run=true` 时调用 Sarama 的 CreateTopic、DeleteTopic、CreatePartitions 或 AlterConfig。
7. 关闭 ClusterAdmin 并将错误返回入口。

## 4. Reassignment 流程

1. 建立 Sarama ClusterAdmin，获取 brokers 和 topic 元数据。
2. 按添加 broker、删除 broker 或调整 RF 的策略生成目标 broker 集合与 topic 集合。
3. 对每个 topic 调用 `topic.OpRun`：
   - `old_plan` 写入 topic 选择 JSON，并调用 Kafka `--generate`；
   - 从脚本标准输出提取 proposed reassignment JSON；
   - `new_plan` 生成目标计划（普通 broker 迁移沿用生成计划，RF 操作改变 replicas）；
   - `write` 写入 `topic_new_<topic>.json`；
   - `--run=true` 时调用 `--execute` 并反复调用 `--verify`，直到检测到完成。
4. `--run=false` 仍会执行步骤 2、3 的计划生成和落盘，但跳过 execute/verify。

## 5. 数据结构

- `topic.Topic` 聚合 topic 概要、按 partition ID 索引的 `PartitionMetadata` 和迁移标记。
- `PartitionPlan` 与 `PartitionAttr` 对应 Kafka reassignment JSON 的 `version`、`partitions`、`topic`、`partition`、`replicas` 和 `log_dirs` 字段。
- `topic.Broker` 保存 broker ID、rack 与地址。
- `cg.GroupDescription` 保存 group ID、状态及 member 的 client ID/host。

## 6. 外部依赖与副作用

- Sarama 与 Kafka Admin API：读取、创建、删除和修改 Kafka 资源。
- Kafka CLI：通过 `./kafka-reassign-partitions.sh` 与 ZooKeeper 交互；脚本必须在相对路径可访问。
- 文件系统：reassignment JSON 写入当前工作目录，可能覆盖同名文件。
- 标准输出：用户可见的 JSON、计划摘要和进度日志。

## 7. 设计限制

当前代码未提供统一配置/认证选项、请求超时策略、统一重试、脚本路径配置、verify 超时或计划文件目录配置。以上是从代码未发现相关实现得出的静态观察，需在后续需求中确认优先级。
