# 系统规格：Kafka Topic Manager 当前基线

## 1. 范围

这是一个通过命令行管理 Kafka topics、consumer groups、brokers 及分区副本分配的工具。规格记录当前代码中可见的能力，不扩展到 Kafka 集群部署、消息生产消费或权限管理。

## 2. 用户与运行环境

- 用户：需要查询 Kafka 元数据，或批量维护 topic、分区和副本分配的运维人员。
- 输入：Kafka bootstrap server 地址列表（逗号分隔）；部分 broker/RF 操作还要求 ZooKeeper 地址和 Kafka 脚本环境。
- 依赖：Sarama ClusterAdmin；broker 迁移/RF 操作要求从进程当前工作目录可执行 `./kafka-reassign-partitions.sh`。
- 当前版本信息：`go.mod` 为 Go 1.17，模块名 `kafka_topic`。

## 3. 功能需求（现状）

### FR-01 查询 brokers

`query_brokers <kafka_servers>` 查询集群 broker 元数据，输出 broker ID、rack、地址等字段。

### FR-02 查询 topics

`query_topics <kafka_servers> <topics>` 查询 topic 概要。输入支持逗号分隔的名称和 `*` 模糊匹配；`*` 被转换为正则表达式片段。查询详情命令 `desc_topics` 还输出分区 leader、replicas、ISR、offline replicas 等元数据。

### FR-03 创建 topics

`create_topics <kafka_servers> <topics> [--run]` 为不存在的精确 topic 名称创建 topic。分区数默认 3，副本数默认 3。未指定 `--run` 时不会调用创建 API。

### FR-04 删除 topics

`drop_topics <kafka_servers> <topics> [--run]` 针对输入中的精确名称删除 topic。未指定 `--run` 时不会调用删除 API。

### FR-05 修改 topic 属性

`modify_topics_attr <kafka_servers> <topics> <key:value> [--run]` 支持：

- `partition:<数量>`：调用 CreatePartitions 增加分区。
- `retention_ms:<毫秒>`：设置 `retention.ms` 配置。

修改前对 topic 名称进行精确匹配；未指定 `--run` 时不会调用修改 API。

### FR-06 增加 broker 后重分配

`add_broker <kafka_servers> <zookeeper_servers> <topics|*> [--run]` 获取当前 broker 列表，并以全部 broker 作为 reassignment 目标，选择输入 topic 生成重分配计划。实际执行时调用 Kafka reassignment shell 脚本并轮询 verify 输出。

### FR-07 删除 broker 前迁移副本

`drop_broker <kafka_servers> <zookeeper_servers> <broker_ids> [--run]` 从保留 broker 列表中排除指定 ID，筛选包含待删除 broker 副本且副本数不超过保留 broker 数量的 topics，然后生成迁移计划。未满足副本数条件的 topic 不会进入迁移计划。

### FR-08 修改副本因子

`modify_topics_rf <kafka_servers> <zookeeper_servers> <topics|pattern> rf:<数量> [--run]` 通过 reassignment 修改匹配 topic 的副本数。当前实现拒绝小于 2 的目标值；`leader_rack` 等其他 key 不支持。

### FR-09 查询 consumer groups

`query_cg <kafka_servers> <groups|pattern>` 输出匹配 consumer group 的 ID 和状态。`desc_cg` 附加输出 group member 的 client ID 和 host。匹配支持逗号分隔名称和 `*`。

## 4. 重要行为与边界

- `--run` 缺省为 false。topic 变更操作在该模式下只读取和打印匹配到的现状；broker/RF reassignment 操作仍会生成旧计划和新计划 JSON 文件，然后跳过执行。
- reassignment 计划文件命名为 `topic_<topic>.json` 和 `topic_new_<topic>.json`，写在进程当前工作目录。
- 命令错误由入口记录并以非零状态退出。
- topic 查询的模糊匹配来自用户输入直接构造正则表达式；当前没有对正则元字符进行转义。
- Kafka shell 命令通过 shell 字符串构造并执行；脚本路径、地址和 topic 字符串来自运行参数/数据。
- broker 查询和 reassignment 的集合遍历依赖 Go map，输出顺序不保证稳定。
- README 中部分旧命令名与当前 Kingpin 命令名不一致；本规格以 `main.go` 当前注册的命令为准。

## 5. 非功能需求（目标约束与现状）

- 远程调用需遵守首次失败等待 3 秒后重试一次的仓库约束；当前实现未见统一重试包装。
- 外部脚本调用应有明确超时、错误输出和退出状态处理；当前 reassignment verify 轮询没有超时。
- 有副作用的操作需让用户能确认目标 topic、broker 和生成计划；当前 broker/RF 命令会打印计划对象，但未提供统一的结构化确认摘要。
- 操作产生的计划文件当前使用相对路径，需在文档与运维流程中明确工作目录。

## 6. 验收条件

1. 帮助信息中的命令名、必选参数、默认值与本规格一致。
2. 查询命令只读取 Kafka 元数据，输出所选 topic/group 的概要或详情。
3. 未指定 `--run` 时，不调用 topic 创建、删除、属性修改或 reassignment execute。
4. 指定 `--run` 时，操作目标限于匹配结果；无法建立连接、解析参数或执行外部命令时返回错误。
5. reassignment 计划包含目标 topic 的 partition、replicas 和 log_dirs，并可供 Kafka 脚本读取。
6. 错误场景需覆盖不支持的属性 key、无效 RF、不可用 broker 数量不足、外部脚本失败及验证未完成等情况。

> 以上为后续验证的验收标准；本次仅进行静态代码分析，没有运行测试或连接 Kafka 集群。
