# Go 项目学习文档

- 对应标准：`Documents/go/go-project-standard.md` V6
- 更新时间：2026-12-08 16:47（Asia/Shanghai）
- 当前代码基准：`main` 分支工作区（基准 commit `e65ed87`；含本次 consumer group 边界调整）
- 旧版对比基准：本地 `old-release` 分支，commit `dba1ade`

## 1. 项目结构和调用入口

项目使用 Go 1.19，版本声明见 `go.mod` 和 `Documents/SDD/constitution.md`。代码按命令入口、应用用例、领域数据、外部适配器和共享能力分层：

| 目录 | 职责 | 主要代码 |
| --- | --- | --- |
| `cmd/kafka-topic/` | 注册 CLI 参数、创建进程 context、组装依赖并分派命令 | `main.go` 的 `main`、`run` |
| `internal/app/topics/` | topic 查询、匹配、创建、删除和修改 | `Topics`、`QueryTopicsRun`、各变更用例 |
| `internal/app/consumergroups/` | consumer group 查询和匹配编排 | `DescConGroups`、`selectGroupNames` |
| `internal/app/reassignment/` | broker 迁移、topic 副本重平衡和 RF 调整流程 | `brokerReassignmentContext`、`topicReassignment`、`topicRFPlan` |
| `internal/app/ports/` | 定义应用用例需要的外部能力 | `TopicAdmin`、`ConsumerGroupAdmin`、输出端口、`TopicReassignmentIO` |
| `internal/domain/topic/` | Kafka topic、partition、broker 的领域数据 | `ShortTopic`、`PartitionMetadata`、`Topic`、`Broker` |
| `internal/adapters/` | 对接 Sarama、终端、文件系统和 Kafka 外部脚本 | `kafkaclient`、`consumeroutput.Stdout`、`reassignmentio.LocalAdapter` |
| `internal/platform/` | 跨用例的只读重试、匹配、日志和 JSON 格式化 | `retry.DoReadOnly`、`matching.Names`、logger、prettyjson |

运行路径是 `main` 创建可响应中断信号的 context，`run` 解析子命令并把 context、Kafka 管理客户端工厂和需要的文件/脚本 adapter 传给应用用例。跨多个 topic 或 broker 步骤的执行顺序位于 `internal/app/reassignment/`，命令入口只选择并调用用例。

## 2. 主要数据结构

- `topic.ShortTopic` 保存 topic 名称、分区数、副本因子和 retention 配置。
- `topic.PartitionMetadata` 保存 partition ID、leader、副本、离线副本和 ISR。
- `topic.Topic` 组合概要、partition 元数据和迁移状态；`topic.Broker` 保存 broker ID、rack 和地址。
- `topics.Topics` 保存查询得到的 topic 数据和匹配结果。它被 reassignment 用例跨 package 嵌入或读取，因此共享字段和 `GetAllTopics`、`GetPrint` 方法保持导出；Kafka 客户端与输出依赖通过 `OpTopics` 的构造函数注入。
- `topics.OpTopics` 为 topic 变更和 reassignment 共享基础 topic 状态，并由 `internal/app/reassignment` 跨包嵌入，因此保持导出。只在 `internal/app/topics` 内使用的 `opTopics` 接口以及创建、删除、修改的具体操作类型保持未导出；`run` 统一控制是否执行写操作，各具体类型必须实现自己的 `operate`。
- `reassignment.brokerReassignmentContext` 汇总 broker Admin 端口、topic 操作用例、计划和 context；应用层只依赖 `ports.BrokerAdmin` 与领域 `topic.Broker`，Sarama 类型留在 adapter。`topicReplicaRepairForBrokerRemoval` 保存解析一次后的待移除 broker ID 列表。
- `reassignment.topicReassignment` 保存单个 topic 的当前计划、目标计划、broker 集合、脚本/文件端口和调用方 context。`topicReassignmentOperation` 用小接口描述读取计划、生成目标计划和执行迁移的步骤。
- consumer group 的应用结果模型定义在 `ports` 中，Sarama 详情在 `kafkaclient` adapter 中转换；终端 JSON 展示结构私有保留在 `consumeroutput` adapter，并通过 JSON tag 兼容原字段名。

## 3. 接口和外部实现

接口/依赖定义位于调用方的 `internal/app/ports/kafka.go`：

- `BrokerAdminFactory`、`TopicAdminFactory`、`ConsumerGroupAdminFactory` 分别创建 app 层最小端口；由 `kafkaclient` adapter 适配 Sarama。`BrokerOutput`、`ReassignmentSummaryOutput`、`TopicOutput`、`ConsumerGroupOutput` 由 CLI 注入，对应输出 adapter 实现。
- `TopicReassignmentIO` 声明运行 reassignment 脚本、生成计划文件路径和写入计划文件的能力。`reassignmentio.LocalAdapter` 实现它。

`kafkaclient.NewAdmin` 读取环境配置并设置 Sarama 超时和 TLS/SASL 参数，客户端构造失败直接返回，不自动重试。`LocalAdapter` 使用 `exec.CommandContext` 传入参数数组，并负责计划文件路径校验和文件写入；本地文件操作不重试。

`internal/platform/retry.DoReadOnly` 只用于只读远程操作：网络临时故障首次失败后等待 3 秒重试一次，确定性错误不重试。Kafka 写操作和本地文件操作不重试；reassignment execute 失败后只核验状态，不再次提交。Sarama 的部分 Admin 方法本身不接收 context，因此其单次网络调用仍依赖 Sarama 配置的读写与 Admin 超时。

`internal/app/reassignment/dependencies.go` 负责 Kafka server/ZooKeeper 地址校验和 Admin 资源生命周期。Broker、topic Admin 使用各自端口；嵌套创建 Admin 失败时也会关闭已创建的资源。RF 参数由 `parseTargetRF` 解析，待移除 broker ID 在入口处只解析一次。

## 4. 与 `old-release` 分支的详细对比

本节按本地分支实际代码逐项对照：旧版是 `old-release` 的 `dba1ade`，当前结构基准是 `main` 的 `e65ed87`。文件映射依据两个提交的源码树，不把“目录移动”和“职责变化”混为一谈。

### 4.1 文件和 package 的迁移

| 旧版（`old-release`） | 当前 `main` | 变化说明 |
| --- | --- | --- |
| 根目录 `main.go` | `cmd/kafka-topic/main.go` | 参数注册和命令分派进入独立 CLI 入口；当前 `main` 建立 signal context，`run` 负责分派和返回错误。 |
| `topic/topic.go` | `internal/domain/topic/topic.go` | `Topic`、`ShortTopic`、`PartitionMetadata`、`Broker` 移入领域数据 package；主要字段形状保留。 |
| `topics/topics.go`、`topics/op.go` | `internal/app/topics/topics.go`、`internal/app/topics/op.go` | topic 查询、过滤和写操作仍在一个应用 package 内，但开始共享平台匹配与只读查询重试能力；仅包内使用的动作类型改为未导出。 |
| `cg/cg.go` | `internal/app/consumergroups/cg.go` | consumer group 查询保留；旧版持有多份集合和客户端的 `ConsumerGroup` 状态对象被移除，查询状态改为函数内局部变量。Kafka 访问和终端输出分别经 port 与 adapter 隔离。 |
| `topics_reassign/broker.go`、`topics_reassign/add.go`、`topics_reassign/rf.go` | `internal/app/reassignment/broker.go`、`broker_reassignment.go`、`topic_rf_adjustment_flow.go` | broker 查询、扩容、移除修复和 RF 调整被放入统一 reassignment 应用 package，并复用共同 broker/topic 迁移流程。 |
| `topic/rs_broker.go`、`topic/rs_rf.go` | `internal/app/reassignment/topic_reassignment.go`、`topic_rf_adjustment.go` | 单 topic 计划生成、执行、验证和 RF 目标计划从旧领域 package 移入用例实现；计划数据结构改为 package 私有。 |
| `logger/logger.go`、`prettyjson/prettyjson.go` | `internal/platform/logger/`、`internal/platform/prettyjson/` | 共享日志和终端 JSON 格式化能力移入内部平台 package。 |
| 旧版没有独立对应 package | `internal/app/ports/`、`internal/adapters/`、`internal/platform/matching/`、`internal/platform/retry/` | 新增依赖契约、外部 I/O adapter、共享匹配和重试组件。 |

### 4.2 领域与 topic 操作结构

| 结构 | `old-release` 的定义和用途 | 当前 `main` 的定义和用途 |
| --- | --- | --- |
| Topic 数据 | `topic.Topic` 嵌入 `ShortTopic`，并含 `PMs map[int32]*PartitionMetadata`、`IsMove`；`Broker` 保存 `BrokerID`、`Rack`、`Addr`。 | `internal/domain/topic/topic.go` 保留同一组主要模型和字段。变化以 package 边界调整为主；应用仍通过导出字段在 package 间传递这些模型。 |
| 查询状态 | `topics.Topics` 含 `AD`、`AllTP`、`InputTopicStr`、`ExistTP`、`NotExistTP`、`IsDetail`；`GetAllTopics()`、`AnalyzeInputTopics()`、`GetPrint()` 共同操作这份状态。 | `internal/app/topics.Topics` 只保存输入、匹配状态和结果，不再持有 Kafka 客户端。`GetAllTopics(ctx)`、`GetPrint()` 由嵌入的 `OpTopics` 用注入端口转调；应用通过 `TopicAdmin` 查询，输出交给 `TopicOutput`。读取 topics 和 partition 元数据走统一 retry。 |
| 写操作基类 | `topics.OpTopics` 嵌入 `Topics` 并保存 `IsRun`；导出的 `OpTopicsInterface` 声明 `GetIsRun`、`AnalyzeInputTopics`、`Operate`，`Run` 负责顺序调用。 | `OpTopics` 仍导出，因为 reassignment package 会嵌入它并访问基础状态。操作调度接口改成私有 `opTopics`，方法使用小写；`run` 接收 context。`dropTopics`、`createTopics`、`modifyTopics` 及其计划/参数字段都只供本 package 内部使用。 |
| create/drop/modify | `DropTopics`、`CreateTopics`、`ModifyTopics` 是导出结构，分别保存计划 map/list、分区/副本参数或属性键值；各自实现导出的 `Operate()`。 | 三种具体操作类型和实现方法变为私有；CLI 仍通过包外入口 `DropTopicsRun`、`CreateTopicsRun`、`ModifyTopicsRun` 调用。参数变量改为 mixedCaps，远程写操作使用入口传入的 context。 |
| topic 匹配 | `topics.FuzzySearch` 在 topic package 内将 `*` 转为正则后匹配。 | `topics.FuzzySearch` 调用共享 `matching.Names`；共享实现转义普通正则字符，只把 `*` 作为通配符，并排序、去重结果。 |

### 4.3 consumer group 状态和输出结构

旧版 `cg.ConsumerGroup` 同时保存 `AllConGroupsMap`、`AllConGroups`、`ExistGroups`、Sarama `AD`、详情 map `GD`、概要 map `GDShort` 和 `isDetail`。`DescConGroups` 通过 `listConsumerGroups` 创建并修改这个对象，再从对象中取出匹配和展示数据。

当前 `DescConGroups(ctx, ...)` 不再返回或维护一个长期状态结构：

1. 创建 Admin，列出 groups，选择名称并排序。
2. 查询选中 groups 的详情。
3. 将按输入顺序整理的应用结果交给注入的 `ConsumerGroupOutput`；JSON 格式化和标准输出由 `consumeroutput.Stdout` 负责。

应用端口中的 `ConsumerGroupInfo` 和 `ConsumerGroupMember` 承接 Sarama adapter 转换后的结果；输出 adapter 使用私有 JSON DTO，保留旧输出中的 `ClientId`、`GroupId`、`State` 等字段名。consumer group app 不导入 Sarama，也不直接写标准输出。

### 4.4 broker 和 RF reassignment 结构

旧版 broker 用例状态分散在几类可导出结构中：

- `OperateBrokers` 保存 `AD`、topic 查询状态、`LeftBrokers`、`PlanMoveTopics`、`ZkAddr` 和 `IsRun`。
- `AddBrokers` 嵌入 `OperateBrokers`，实现 `AnalyzeBroker()` 和 `AnalyzeInputTopics()`；`DropBrokers` 额外保存 `DeleteBrokerStr`、`DeleteBrokers`。
- `OperateRFs` 嵌入 `OperateBrokers`，另存 `AllMatchTP`、`Brokers`、`NewRF`。
- `topic.OperateTopic` 保存一个 topic 的 `oldPP`、`newPP`、`newFname`、`LeftBrokers`、`ZkAddr`、`IsRun` 和 broker map；`OperateTopicRF` 在此基础上生成新的副本因子计划。
- `PartitionAttr` 和 `PartitionPlan` 表示 reassignment JSON；`OpTopicInterface` 规定 `old_plan`、`new_plan`、`write`、`exec` 和 `verify` 步骤。

当前将上述状态拆成更窄的私有结构：

- `brokerReassignmentContext` 嵌入 `topics.OpTopics`，集中保存 `availableBrokerIDs`、topic 计划、ZooKeeper 地址、I/O port 和调用方 context。
- `topicReplicaRebalanceAfterBrokerAddition` 只包一层共同上下文；`topicReplicaRepairForBrokerRemoval` 额外保存待移除 broker ID 和集合；`topicRFAdjustment` 额外保存匹配 topics、broker map 和目标 RF。
- `topicReassignment` 保存嵌入的领域 `Topic`、`currentPlan`、`targetPlan`、目标计划路径、broker 数据、执行开关、context 和 `TopicReassignmentIO`。
- `topicReassignmentOperation` 把单 topic 工作拆成 `loadCurrentPlan`、`buildTargetPlan`、`writeTargetPlan`、`executeReassignment` 等私有步骤；JSON 结构对应改名为 `partitionAssignment` 和 `reassignmentPlan`。
- `topicRFPlan` 嵌入 `topicReassignment` 并保存 `newRF`；它负责在共同计划流程中生成 RF 调整后的 partition 分配。

### 4.5 调用链和依赖边界

**旧版 topic 创建/删除/修改：** 根目录 `main.go` 解析参数 → 调用 `topics.*Run` → 入口函数创建 `sarama.NewClusterAdmin` → 构造 `CreateTopics`、`DropTopics` 或 `ModifyTopics` → `Run` 调用 `AnalyzeInputTopics`，并在 `--run` 对应的 bool 为真时调用 `Operate`。

**当前 topic 创建/删除/修改：** `cmd/kafka-topic/main.go` 建立 signal context → 注入 `kafkaclient.NewAdmin` → `internal/app/topics.*Run(ctx, ...)` 创建 Admin → 私有 `run(ctx, op)` 执行分析和可选写操作。Admin 的关闭仍由创建它的入口函数负责。

**旧版 broker/RF 迁移：** `main.go` 直接调用 `topics_reassign.AddBrokersRun`、`DropBrokersRun` 或 `ModifyRfRun`。这些入口各自创建 Sarama Admin；操作计划类型在 `topic` package 中创建，并通过 `topic.OpRun` 生成计划、写文件、按开关执行和验证。

**当前 broker/RF 迁移：** CLI 把 Admin 工厂、`LocalAdapter` 和 context 传入 reassignment 用例；`runTopicReassignments` 按顺序调用 broker 分析、topic 分析、计划构造，再逐 topic 生成文件；只有启用执行开关时才执行脚本并核验状态。计划文件和脚本调用通过 `TopicReassignmentIO` 接口转到 adapter。

**主要边界变化：** 旧版应用入口直接创建 Kafka 客户端并调用文件/进程功能；当前客户端构造位于 `kafkaclient`，计划文件和脚本由 `reassignmentio.LocalAdapter` 实现。topic、consumer group 和 broker 用例均通过端口隔离 Sarama；终端输出由输出 adapter 实现。

### 4.6 CLI 和运行语义变化

| 功能 | `old-release` 命令 / 入口 | 当前 `main` 命令 / 入口 |
| --- | --- | --- |
| 新增 broker 后重平衡 | `add_broker` / `AddBrokersRun` | `rebalance_topic_replicas_after_broker_addition` / `RebalanceTopicReplicasAfterBrokerAdditionRun` |
| 移除 broker 前修复副本 | `drop_broker` / `DropBrokersRun` | `repair_topic_replicas_for_broker_removal` / `RepairTopicReplicasForBrokerRemovalRun` |
| 调整 RF | `modify_topics_rf` / `ModifyRfRun` | `adjust_topics_rf` / `AdjustTopicsRFRun` |
| topic / consumer group 操作 | 由根 `main.go` 分派到 `topics`、`cg`、`topics_reassign` | 由 `cmd/kafka-topic/main.go` 分派到 `internal/app` 对应用例 |

当前项目仅对只读远程操作的临时网络故障等待 3 秒重试一次；Kafka 非只读操作和本地文件操作不重试，并从 CLI 入口传递可取消 context。旧版 reassignment 通过字符串拼接 shell pipeline 进行计划生成/验证，当前 adapter 使用参数数组和 `exec.CommandContext`。这些变化会影响调用接口与失败/取消路径，调用旧函数签名的外部脚本或代码需按当前入口调整。

## 5. 阅读路径

建议按一次 broker reassignment 阅读：

1. 从 `cmd/kafka-topic/main.go` 的对应 `case` 查看参数和依赖如何传入。
2. 到 `internal/app/reassignment/broker_reassignment.go` 查看用例参数校验与状态初始化。
3. 到 `internal/app/reassignment/broker.go` 查看 broker/topic 分析和计划执行顺序。
4. 到 `internal/app/reassignment/topic_reassignment.go` 查看计划生成、执行、状态核验和 context 取消路径。
5. 查看 `internal/app/ports/kafka.go` 和 `internal/adapters/reassignmentio/local.go`，确认应用依赖的契约及本地实现。
6. 查看 `internal/domain/topic/topic.go` 理解流程使用的 topic 与 broker 数据。
