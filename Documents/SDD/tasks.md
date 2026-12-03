# 差距与后续工作

此清单用于记录当前实现与目标规格之间的差距。每项同时列出代码现状和静态核对结果，便于判断任务是否仍需澄清或实现。状态只代表源代码审阅结果，不表示已在 Kafka 集群验证。

## P0：澄清约束与操作安全

### 1. 明确 `--run` 的预期

- **状态：部分明确，操作约定仍待确认。**
- **当前实现：** topic 操作通过 `topics.Run` 检查 `GetIsRun()`；默认值为 `false` 时只查询并打印，不调用创建、删除或属性修改 API。broker/RF reassignment 流程会先生成旧计划和新计划文件，之后才根据 `--run` 决定是否执行脚本。
- **静态核对结果：** `--run` 不等于完全无副作用的预演：重分配预演会在当前工作目录写计划文件。是否应拆为独立 plan/execute 命令、预演是否允许写文件，仍需运维确认。
- **代码位置：** `topics/op.go` 的 `Run`；`topic/rs_broker.go` 的 `OpRun`。

预期：broker/RF reassignment 流程会先生成旧计划和新计划文件


### 2. 明确 reassignment 文件位置、覆盖和清理策略

- **状态：路径和覆盖行为可确定；保留期限与清理方式未定义。**
- **当前实现：** `topic_<topic>.json` 和 `topic_new_<topic>.json` 使用相对路径，写入进程当前工作目录。打开文件时使用 `O_TRUNC|O_CREATE`，同名文件会被覆盖。
- **静态核对结果：** 没有自动清理、保留期限或备份机制。topic 名称直接进入文件名，路径约定依赖调用时的工作目录。
- **代码位置：** `topic/rs_broker.go` 的 `old_plan`、`write`。

预期：打开文件时使用 `O_TRUNC|O_CREATE`，同名文件会被覆盖。


### 3. 明确 Kafka 版本、ZooKeeper/Bootstrap 兼容范围和脚本路径

- **状态：部分明确，兼容范围及配置方式待确认。**
- **当前实现：** `go.mod` 声明 Go 1.17，并使用 Shopify Sarama。Kafka shell 脚本以 `./kafka-reassign-partitions.sh` 调用，要求脚本位于进程当前工作目录；代码没有独立的脚本路径配置项。
- **静态核对结果：** 源码和 SDD 没有明确支持的 Kafka 版本范围，也没有配置兼容矩阵。实际脚本版本与部署目录尚未确认。

预期：不明确 支持的 Kafka 版本范围


### 4. 明确认证、TLS/SASL、超时和重试需求

- **状态：尚未实现统一配置，需求待确认。**
- **当前实现：** 多处通过 `sarama.NewClusterAdmin(servers, nil)` 使用默认 Sarama 配置。未发现统一的 TLS/SASL 配置、调用超时或远程调用重试封装。
- **静态核对结果：** 对应配置需要在集群版本、认证方式和运维要求确认后设计。当前实现不符合项目要求的“首次失败后等待 3 秒重试一次”。

预期：通过 `sarama.NewClusterAdmin(servers, nil)` 使用默认 Sarama 配置，后续实现 首次失败后等待 3 秒重试一次

## P1：修正已观察到的脆弱点

### 5. 避免 shell 字符串拼接，为轮询增加超时和取消机制

- **状态：部分实现，风险仍存在。**
- **当前实现：** reassignment 的 `--execute` 调用使用 `exec.Command` 参数列表；计划生成和 verify 调用仍构造 shell 命令字符串并通过 `bash -c` 执行。verify 每 5 秒轮询一次，没有总超时或取消机制。
- **静态核对结果：** 参数列表只覆盖执行步骤，不能消除计划生成和 verify 阶段的命令拼接风险；轮询可能无限持续。
- **代码位置：** `topic/rs_broker.go` 的 `exec`、`verify`、`old_plan`。

预期：verify 每 5 秒轮询一次，没有总超时或取消机制。 增加超过10分钟就停止。

### 6. 校验 topic/group 输入及 RF、partition 参数

- **状态：部分校验，仍有未处理输入和边界。**
- **当前实现：** 创建和删除 topic 使用精确名称匹配；topic 查询、broker 增加和 RF 操作支持把 `*` 转成正则表达式。RF 会解析整数并拒绝小于 2 的目标值；partition 会解析整数后转换为 `int32`。
- **静态核对结果：** 正则编译错误被忽略；`modify_topics_attr` 对 `key:value` 直接按冒号切分，缺少冒号时可能越界；数值转换没有完整范围校验。RF 扩容在可用 broker 数不足时可能导致随机切片越界。输入为空、目标值与当前值关系等边界没有统一校验。删除 broker 的非 `*` topic 输入分支也没有返回“不支持”错误。
- **代码位置：** `topics/topics.go` 的 `FuzzySearch`；`topics/op.go` 的 `ModifyTopicsRun`；`topics_reassign/rf.go`；`topics_reassign/add.go`。



### 7. 完整报告 reassignment 计划错误，避免固定行号解析

- **状态：尚未解决。**
- **当前实现：** 计划生成通过 `bash -c` 执行，失败时返回 `cmd.Run()` 错误；stdout/stderr 主要写入 debug 日志。成功后按输出切片的固定相对行号提取 JSON，再反序列化。
- **静态核对结果：** 脚本输出格式变化或输出行数不足可能造成切片越界；错误结果不总能携带足够的 stderr 与操作上下文。
- **代码位置：** `topic/rs_broker.go` 的 `old_plan`。



### 8. 统一错误语义并逐项报告批量操作结果

- **状态：尚未解决。**
- **当前实现：** 创建 topic 遇到“已存在”时记录日志并返回 `nil`；删除 topic 遇到“不存在”时也会返回 `nil`。两个分支都会结束当前批次。删除目标为空时只记录错误日志，函数仍返回 `nil`。其他批量错误通常在第一个失败项处返回。
- **静态核对结果：** 调用方可能收到成功结果，但后续项尚未处理；目前没有逐项成功/失败汇总，也没有统一的幂等策略。
- **代码位置：** `topics/op.go` 的 `CreateTopics.Operate`、`DropTopics.Operate`。

### 9. 传播 consumer group 列表错误，跳过空匹配查询

- **状态：尚未解决。**
- **当前实现：** `DescConGroups` 接收 `listConsumerGroups` 的返回后，没有先检查其错误，随后创建新的 ClusterAdmin 并覆盖 `err`。匹配结果为空时仍调用 `DescribeConsumerGroups`。
- **静态核对结果：** 列表失败可能被后续步骤掩盖；空输入或无匹配项会触发无意义的 describe 请求。列表和详情查询还分别创建 ClusterAdmin。
- **代码位置：** `cg/cg.go` 的 `DescConGroups`、`listConsumerGroups`。

### 10. 明确 RF 缩容/扩容策略并保证 replicas 与 LogDirs 一致

- **状态：策略部分明确，安全边界仍未解决。**
- **当前实现：** 缩容保留 replicas 和 LogDirs 切片前 N 项；扩容从未使用的 broker 中随机选择，并随机选择已有 LogDirs 作为新增副本的 LogDir。
- **静态核对结果：** 扩容结果不可重复。可用 broker 或 LogDirs 数量不足、LogDirs 长度与副本数不一致时，切片操作可能越界；当前没有事前校验。
- **代码位置：** `topic/rs_rf.go` 的 `new_plan`；`topic/rs_broker.go` 的 `rf_getN`、`rf_getNStr`。

## P2：规格与维护性

### 11. 让 README 用法与当前 CLI 命令一致

- **状态：尚未解决。**
- **当前实现：** CLI 命令以 `main.go` 中 Kingpin 注册的名称为准；SDD 基线也按当前注册名描述。
- **静态核对结果：** `ReadMe.md` 仍包含与当前 CLI 注册不一致的旧命令用法，用户照 README 执行可能找不到对应命令。

### 12. 为所有输出排序

- **状态：部分实现。**
- **当前实现：** topic 摘要和 consumer group ID 在输出前排序。
- **静态核对结果：** broker、topic 分区详情及若干 map 遍历仍不保证稳定顺序；相同输入的输出可能因 map 遍历顺序不同而变化。
- **代码位置：** `topics/topics.go` 的 `GetPrint`；`cg/cg.go` 的 `DescConGroups`；`topics_reassign/broker.go`。

### 13. 补齐中文文件/函数注释和自动化验证策略

- **状态：尚未解决。**
- **当前实现：** 部分代码已有中文注释，但文件功能及各函数功能注释没有统一覆盖。当前没有发现围绕上述管理操作的自动化测试；`test02/main.go` 是独立示例程序，不是 Go 测试文件。
- **静态核对结果：** 需要先补齐注释，再定义可在不连接真实集群的条件下执行的验证策略。此次没有运行构建或测试。

### 14. 在集成环境定义并执行验收场景

- **状态：尚未验证。**
- **当前实现：** 代码提供查询、默认不执行变更的 topic 操作，以及 broker/RF reassignment 流程；没有本次审阅对应的集成环境运行记录。
- **静态核对结果：** 只读查询、预演、真实 topic 修改、reassignment 成功、脚本失败和验证超时等场景仍需在批准的测试集群中验收。本次没有连接 Kafka/ZooKeeper，也没有执行集群变更。

## 本次核对范围与限制

- 核对时间：2026-12-03；依据本机当前源文件静态审阅。
- 当前目录没有 `.git`，因此本清单描述的是磁盘上的代码状态，不能据此确认某个远端分支或提交与本地完全一致。
- 未运行 `go test`、构建或静态检查；未连接 Kafka/ZooKeeper。
- 本清单中的“部分实现/尚未解决”是代码审阅结论，不等同于集群运行结果。后续仍需运维确认真实脚本、参数约定、Kafka 版本与认证配置。
