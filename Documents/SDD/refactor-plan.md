# Kafka Topic Manager 完整重构计划

## 1. 目的与范围

本计划描述将当前 `kafka_topic` Go CLI 重构为可维护、可验证且操作边界清楚的实现。功能逻辑以当前代码为依据，重构时维持已有命令和正常场景行为；已识别的错误处理、输入校验、超时和稳定性问题按本计划修正。

本次范围覆盖 `tasks.md` 中 P0、P1、P2 的 14 项差距：

- topic 查询、创建、删除、分区和 retention 修改。
- broker 查询、broker 增删迁移和 RF 调整。
- consumer group 查询及详情。
- reassignment 计划文件、外部 Kafka 脚本执行和验证。
- 输入校验、远程调用、批量错误、输出顺序、自动化验证及文档。

本次不包含真实环境的 Kafka/ZooKeeper 集群变更；真实集群验收仅在测试集群和操作窗口明确后进行。

## 2. 重构原则

1. **兼容现有 CLI。** 保留 `main.go` 注册的命令名、参数顺序、默认值和 `--run` 开关含义。任何不能兼容的 CLI 改动先更新规格并说明迁移方式。
2. **保留领域操作逻辑。** 创建/删除/修改 topic、按 broker 过滤迁移 topic、调整 RF 等策略以当前实现为基线；修复边界和错误处理，不悄悄替换业务规则。
3. **集群变更默认受控。** 不传 `--run` 时不执行 Kafka 变更或 reassignment `--execute`。当前 reassignment 预演仍会生成计划文件；本次先保持此行为，并把该文件副作用明确打印和记录。若决定让预演完全只读，作为规格决策处理。
4. **保留计划文件兼容性。** 默认文件名继续采用 `topic_<topic>.json`、`topic_new_<topic>.json`，默认目录继续为当前工作目录；明确覆盖行为，并设计可选目录配置，避免改变现有部署脚本。
5. **错误必须可见。** 不把“已存在”“不存在”或空目标静默当作整批成功；批量任务逐项处理并汇总错误。
6. **结果可重复。** 所有输出和计划顺序稳定；RF 扩容选择策略可重复且事前校验 broker 与 `log_dirs` 数量。
7. **遵守 Go 1.17 与仓库规则。** 保持现有模块和语言，远程调用实现首次失败、等待 3 秒、重试一次的策略；代码文件添加中文文件/函数用途注释。

## 3. 目标模块边界

保留现有代码目录，围绕职责整理调用边界，不为层次结构新增无用包装：

| 层 | 现有目录/计划职责 |
|---|---|
| CLI 与命令分派 | `main.go`：解析参数、构造配置、调用用例、统一退出码；不直接实现 Kafka 业务逻辑 |
| Topic 用例 | `topics/`：topic 元数据读取、查询匹配、创建/删除/属性修改 |
| Broker/RF 用例 | `topics_reassign/`：broker 集合分析、迁移对象筛选和批量编排 |
| Reassignment 领域与执行 | `topic/`：计划数据模型、旧计划到目标计划的转换、文件读写和脚本适配 |
| Consumer group 用例 | `cg/`：列表、匹配、详情转换及稳定输出 |
| 共享匹配逻辑 | 视复用情况建立 `matching/` 包，统一逗号列表和 `*` 通配符处理 |
| Kafka 客户端设置 | 在现有结构中集中构造 Sarama Admin；统一超时、可选认证参数与重试入口，不在各命令重复创建默认客户端 |
| 日志与格式化 | `logger/`、`prettyjson/`：保留现有职责，确保格式化错误可返回，不忽略 |

## 4. 具体重构项

### 4.1 CLI、配置和 Kafka 客户端

- 保留当前命令名：`query_brokers`、`query_topics`、`desc_topics`、`create_topics`、`drop_topics`、`modify_topics_attr`、`add_broker`、`drop_broker`、`modify_topics_rf`、`query_cg`、`desc_cg`。
- 统一校验 server 列表、必填项和 `key:value` 格式；在连接集群前拒绝空地址和无效参数。
- 集中构造 Sarama 配置，设置明确的连接/读写/管理员超时；提供可选的 TLS/SASL 配置入口，不在代码中写入凭据，不记录密码或 token。
- 所有远程调用遵循等待 3 秒后重试一次。对于创建、删除、执行 reassignment 等有副作用的操作，先定义幂等或状态复查规则，避免未知结果时盲目重复变更。

### 4.2 Topic 查询与变更

- 统一精确名称和 `*` 通配匹配；把非 `*` 的正则字符视作普通字符；返回匹配错误并排序结果。
- 检查 topic 元数据响应为空、分区元数据错误等情况。
- 创建校验分区数和 RF 为有效正整数；partition 修改要求目标总分区数大于当前值；retention 只允许 `-1` 或非负整数。
- 删除/修改空输入返回错误；批量项排序执行，收集每项成功/失败，不因某项竞争状态结束整个批次。
- `--run=false` 只查询和显示将操作的对象；`--run=true` 才调用写 API。

### 4.3 Consumer group 查询

- 只创建一个 ClusterAdmin 实例；立即处理 `ListConsumerGroups` 错误并复用该实例查询详情。
- 空匹配直接返回，不调用 describe；匹配和成员输出均排序。
- 详情仍保持当前字段：group ID、state、client ID、client host。

### 4.4 Broker 与 RF reassignment

- 保留 add broker 使用全部可用 broker 作为目标、drop broker 排除指定 broker 并筛选受影响 topic 的当前策略。
- 保留 RF 缩容的当前副本保留顺序；RF 扩容按排序后的 broker ID 稳定选择，检查可用 broker 数量。
- 检查每个 partition 的 `replicas` 与 `log_dirs` 长度，并在生成计划前报告不一致或目标 RF 不可实现。
- 将脚本名、计划目录和操作超时放入配置；默认脚本路径与计划文件命名保持兼容。
- 所有进程调用使用参数数组与 `exec.CommandContext`，不经过 `bash -c`；标准输出/错误输出保留供错误诊断。
- 计划生成通过 JSON 边界解析 proposed configuration，不按固定行号切片；验证输出解析为明确的进行中/成功/失败状态。
- reassignment 轮询有总超时、取消机制和进度信息。发现已有任务时返回明确状态，不伪装为本次成功。

### 4.5 错误、日志和输出

- 统一为错误附加操作名、topic/group/broker 标识和底层错误；敏感认证值不进入日志。
- 批量操作结束后返回汇总错误；对于安全的幂等冲突，转为单项结果而非提前结束。
- map 遍历产生的用户输出与计划内容全部排序。
- formatter 错误向调用者传播，不忽略。

### 4.6 注释、测试和文档

- 为新增/重构的每个 Go 文件添加中文功能说明，为函数添加中文用途说明。
- 添加纯逻辑单元测试：参数解析、精确/模糊匹配、空匹配、RF 计划边界、输出排序、批量错误汇总和脚本输出解析。
- 通过接口注入隔离 Kafka Admin 与外部脚本；单元测试不得连接真实集群，也不得执行真实变更。
- CLI 帮助、`ReadMe.md`、`system-baseline.md`、`design.md`、`tasks.md` 与实现保持一致。
- 真实集群验收另列执行记录，不把未连接集群写成已通过。

## 5. 计划阶段与交付顺序

| 阶段 | 内容 | 交付/退出条件 |
|---|---|---|
| A. 行为基线 | 对照 CLI、源代码和 README，记录兼容行为；明确预演文件副作用、Kafka 版本、认证和脚本版本的默认策略 | `system-baseline.md` 的接口与未知项可评审 |
| B. 公共基础 | 参数校验、匹配、错误汇总、客户端配置、重试入口和测试替身 | 公共逻辑有单元测试；无集群连接 |
| C. Topic/Group | 重构查询、创建、删除、属性修改和 group 查询 | 输入与输出稳定，批量错误明确 |
| D. Reassignment | 重构 RF/broker 计划、JSON 解析、脚本执行及有限轮询 | 计划可解析、无 shell 拼接、超时路径清晰 |
| E. 整体验收 | 更新 README/SDD，执行本地自动化验证和 CLI 帮助检查 | SDD 验收项逐项标注通过/未验证 |
| F. 集成交付 | 如有测试集群，则执行只读、预演和批准的变更场景；形成完整交付 | 不在生产集群执行未经批准的写操作 |

最终交付作为一个完整版本供审阅；代码实施在 `codex/full-refactor-kafka-topic` 工作分支进行。当前计划目标是完成后再更新 `old-release`，不会在重构中途推送不完整状态。

## 6. 验收标准

1. 所有现有 CLI 命令仍可解析，帮助信息与 README/规格一致。
2. 无效输入在建立 Kafka 连接前返回清晰错误；模糊匹配错误不会被忽略。
3. 默认模式不会执行 Kafka 写操作；reassignment 计划文件副作用符合规格且可预测。
4. 所有批量操作处理完目标项后准确报告失败项，不把部分执行误报为整体成功。
5. RF 计划对可用 broker 不足、`replicas`/`log_dirs` 不一致等边界返回错误，不发生切片越界。
6. 外部命令不使用 shell 字符串拼接；进程、重试和轮询都能在指定超时内结束。
7. 同一输入生成相同的排序结果和 RF 计划。
8. 单元测试覆盖主要纯逻辑与错误路径；测试不访问真实 Kafka/ZooKeeper。
9. 文档区分静态实现结果、本地自动化结果和真实集群验收结果。

## 7. 工期估算与假设

- 预计 **4–6 个工作日**完成代码重构、单元测试、文档和本地验收。
- 如需真实 Kafka/ZooKeeper 测试环境验收，预计额外 **1–2 个工作日**，取决于环境和运维窗口。
- 估算假设：维持 Go 1.17、保持 CLI 兼容、沿用 Sarama 现有依赖、旧 reassignment 脚本在测试环境可用。
- Kafka 版本、SASL/TLS 类型、脚本具体版本和 dry-run 是否允许写计划文件尚未由运维确认；按兼容默认实施，若要求变更行为则需更新规格与工期。

## 8. 实施结果

- 本计划已在 `codex/full-refactor-kafka-topic` 完整实施，命令接口和既有 topic/broker/RF 操作策略保持兼容。
- 已完成共享匹配与输入校验、集中 Kafka Admin 配置、3 秒后单次重试、批量错误汇总、稳定排序、RF 计划边界校验及 reassignment 参数化调用。
- Reassignment verify 每 5 秒轮询，最长 10 分钟；计划目录/脚本路径可通过环境变量指定，默认文件名和目录行为兼容原实现。
- 已更新 `ReadMe.md`、`Documents/SDD/design.md`、`Documents/SDD/specs/system-baseline.md` 和 `Documents/SDD/tasks.md`。
- 本地 `GOCACHE=/private/tmp/go-build-kafka-topic go test ./...` 已通过；未连接 Kafka/ZooKeeper，未执行集群变更或真实脚本验收。
- 分支尚待交付时再同步到 `old-release`，避免发布不完整版本。
