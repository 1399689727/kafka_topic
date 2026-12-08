# 后续事项

## 已完成

- CLI、应用用例、领域数据、adapter 和共享工具已按职责分层。
- Kafka Admin 与 reassignment I/O 由 CLI 入口注入；topic 数据模型不依赖基础设施。
- 原有 topic、broker、RF 和 consumer group 命令逻辑保留；只读远程查询按临时故障策略重试，输入校验、稳定排序及 10 分钟 verify 上限沿用。

## 待处理

### 验证事项

1. **迁移后本地验证**（登记：2026-12-08 11:25，Asia/Shanghai；更新：2026-12-08，Asia/Shanghai）：本次整改后 `go test ./...`、`go vet ./...`、`gofmt -l` 和 `git diff --check` 均通过。未连接 Kafka/ZooKeeper。
2. **集群验收**（登记：2026-12-08 11:25，Asia/Shanghai）：尚未验证 Kafka 版本、TLS/SASL 配置或实际 reassignment 脚本；未连接 Kafka/ZooKeeper。

### 全项目规则合规整改

1. **[P1] topic 批量写操作响应 context 取消**（已完成：2026-12-08，Asia/Shanghai；登记：2026-12-08，Asia/Shanghai）
   - 在 topic 删除、创建、分区修改和配置修改循环中，于每次 Kafka 写调用前检查 `ctx`；当前正在执行的 Sarama 请求受 SDK 超时限制，取消后不得再启动后续写请求。
   - 验收：fake Admin 在首个写操作时取消 context，后续 topic 写操作调用次数为零；取消错误可返回调用方。

2. **[P1] 完成 broker reassignment 的应用层依赖与输出隔离**（已完成：2026-12-08，Asia/Shanghai；登记：2026-12-08，Asia/Shanghai）
   - 将 `sarama.ClusterAdmin` 和 Sarama broker 类型从 `internal/app/ports`、`internal/app/reassignment` 移至 adapter 边界，由 app 定义最小 broker 管理契约并使用领域数据。
   - 将 broker 列表及 reassignment 计划摘要的标准输出移到输出 adapter，通过依赖注入交给应用用例。
   - 验收：`internal/app` 不导入 Sarama、不直接写标准输出；fake 端口可独立覆盖 broker 查询和计划摘要输出。

3. **[P2] 对齐 Admin 连接初始化与只读重试边界**（已完成：2026-12-08，Asia/Shanghai；登记：2026-12-08，Asia/Shanghai）
   - 检查 `kafkaclient.NewAdmin` 对 `sarama.NewClusterAdmin` 的自动重试；按统一策略，重试仅用于只读远程查询的临时故障，客户端初始化本身不自动重试。
   - 保留只读查询临时故障等待 3 秒重试一次；本地文件和非只读操作不重试。
   - 验收：fake 构造器证明 Admin 创建失败只调用一次；只读查询仍按策略最多调用两次。

4. **[P2] 统一 topic 入口参数校验与 Admin 生命周期**（已完成：2026-12-08，Asia/Shanghai；登记：2026-12-08，Asia/Shanghai）
   - topic 查询、创建、删除和修改入口统一解析并校验 Kafka server 地址；在创建 Admin 前校验 factory、output 等依赖，避免参数无效时先连接 Kafka。
   - 处理 topic 和 consumer group 路径中被忽略的 `Admin.Close` 错误，保持关闭错误可返回。
   - 验收：无效输入或依赖不会调用 factory；Admin 只关闭一次，关闭失败会返回可识别错误。

5. **[P2] 补充 Kafka、输出和本地脚本 adapter 测试**（已完成：2026-12-08，Asia/Shanghai；登记：2026-12-08，Asia/Shanghai）
   - 为 Sarama 响应映射、topic/consumer group JSON 输出、reassignment 命令参数与文件写入错误补充隔离测试。
   - 验收：adapter 测试使用 fake 或临时文件，不连接真实 Kafka、不执行真实集群变更。

6. **[P2] 用结构化错误替代 Kafka 错误文案匹配**（已完成：2026-12-08，Asia/Shanghai；登记：2026-12-08，Asia/Shanghai）
   - 将创建/删除 topic 对“已存在/不存在”的字符串判断改为 `errors.Is`、`errors.As` 或 app 端口定义的具名错误。
   - 验收：测试覆盖可识别的 Kafka 错误和普通错误；不依赖错误文本大小写或文案。

7. **[P2] 清理不可达代码并恢复静态检查通过**（已完成：2026-12-08，Asia/Shanghai；登记：2026-12-08，Asia/Shanghai）
   - 移除 `internal/app/topics/op.go` 中 `modifyTopics.operate` 的不可达 `return nil`。
   - 验收：`go vet ./...` 通过。

8. **[P3] 清理 CLI 示例地址和无条件 debug 输出**（已完成：2026-12-08，Asia/Shanghai；登记：2026-12-08，Asia/Shanghai）
   - 将命令帮助中的内网 IP 替换为占位符；只在启用 debug 时输出调试信息或改用 logger。
   - 验收：CLI help 不包含真实环境地址；默认运行不额外打印 debug 状态。

9. **[P3] 校准 SDD 基线与验证记录**（已完成：2026-12-08，Asia/Shanghai；登记：2026-12-08，Asia/Shanghai）
   - 更新 `Documents/SDD/README.md` 中 Go 文件数量及过期的测试/构建状态；同步 `design.md`、`tasks.md` 的 vet 结果和源码行号。
   - 验收：文档验证状态与最近一次实际执行结果一致，引用的源码位置有效。

### 重试策略整改

1. **[P1] 禁止本地文件和非只读操作自动重试**（已完成：2026-12-08，Asia/Shanghai；登记：2026-12-08，Asia/Shanghai）
   - 移除 topic 创建、删除、分区扩容、配置修改及 reassignment `--execute` 的自动重试；execute 失败后可核验状态，但不再次提交。
   - 只读远程查询仅对临时故障等待 3 秒重试一次；确定性错误直接返回。本地文件操作不重试。
   - 检查 Kafka Admin 连接、计划生成、状态查询等剩余重试点，确保重试对象可安全重复。
   - 验收：测试证明变更调用失败后最多调用一次；只读查询临时故障最多调用两次；取消、超时和错误仍正确传递。

### `internal/app/topics` 重构计划

1. **[P1] 收紧 Kafka SDK 依赖边界**（已完成：2026-12-08 11:34，Asia/Shanghai；登记：2026-12-08 11:25，Asia/Shanghai）
   - 在 `internal/app/ports` 定义 topic 用例实际需要的最小管理接口，由 Kafka adapter 适配 Sarama；避免 `internal/app/topics` 直接依赖 `sarama.ClusterAdmin`。
   - 验收：topic 用例只依赖 app port；adapter 负责 Sarama 类型转换；fake 实现可以独立验证用例。

2. **[P1] 明确变更操作的执行契约**（已完成：2026-12-08 11:34，Asia/Shanghai；登记：2026-12-08 11:25，Asia/Shanghai）
   - 删除 `OpTopics.operate` 的空实现，让每种具体操作都必须实现自己的变更逻辑。
   - `run` 是执行开关的唯一控制点；清理具体 `operate` 方法中因此不可达的 dry-run 分支。
   - 验收：遗漏操作实现时编译失败；`run=false` 时不调用任何 Kafka 写方法，`run=true` 时按操作执行。

3. **[P1] 分离查询结果与终端输出**（已完成：2026-12-08 11:34，Asia/Shanghai；登记：2026-12-08 11:25，Asia/Shanghai）
   - 将 Kafka 客户端和查询结果拆开，避免 `QueryTopicsRun` 关闭客户端后仍把客户端放在返回的 `Topics` 中。
   - 将 `GetPrint` 的格式化和 `fmt.Println` 输出移到命令入口或明确的输出边界；JSON 格式化错误必须返回给调用方。
   - 验收：查询结果不持有已关闭的管理客户端；应用用例不直接写标准输出；格式化失败能传递到调用方。

4. **[P2] 合并输入解析并减少重复计划状态**（已完成：2026-12-08 15:08，Asia/Shanghai；登记：2026-12-08 11:25，Asia/Shanghai）
   - 创建、删除、修改入口分别解析并规范化 topic 名称一次，再将结果传入分析阶段；保留 Kafka 客户端创建前的输入校验。
   - 移除仅在 `operate` 内使用的 `plan*Topics` 字段；创建操作复制名称 slice 后再排序，避免改动原匹配结果。
   - 验收：每个请求只规范化一次 topic 名称；执行结果、排序和错误反馈保持一致。

5. **[P2] 补足 topic 操作用例测试**（已完成：2026-12-08 15:08，Asia/Shanghai；登记：2026-12-08 11:25，Asia/Shanghai）
   - 用 fake 管理接口覆盖查询、创建、删除、修改、执行开关、只读重试与写操作不重试和批量错误汇总；测试不得连接真实 Kafka 或执行集群变更。
   - 验收：关键成功、失败及边界路径均有可重复的本地测试；`go test ./...` 通过。

6. **[P3] 评估分区元数据查询的请求次数**（登记：2026-12-08 11:25，Asia/Shanghai）
   - `GetAllTopics` 当前逐个 topic 调用 `DescribeTopics`；先根据 topic 数量和查询耗时确认是否需要批量查询。
   - 验收：若实施批量查询，需验证返回 topic/partition 数据一致，并记录请求数或耗时对比；没有测量依据时保留现状。

### `internal/app/consumergroups` 重构计划

1. **[P1] 隔离 Sarama、终端输出并校验详情响应**（已完成：2026-12-08 12:18，Asia/Shanghai；登记：2026-12-08 12:15，Asia/Shanghai）
   - 定义最小 consumer group 管理端口和结果输出端口，由 Kafka/console adapter 分别实现；应用用例不直接依赖 Sarama 或写标准输出。
   - 保留现有 JSON 字段名与稳定排序，移除仅包内使用却导出的匹配函数，并校验单组错误、空详情和缺失返回项。
   - 验收：`go build ./...` 通过；应用层不导入 Sarama、不直接输出；consumer group 命令调用注入适配器。

### `internal/app/reassignment` 重构计划

1. **[P1] 建立 reassignment 流程行为基线**（已完成：2026-12-08，Asia/Shanghai；登记：2026-12-08，Asia/Shanghai）
   - 计划加载：覆盖脚本成功、输出缺 JSON/无效 JSON/空 partition、计划文件写入失败；通过 fake 隔离脚本和文件系统。
   - Broker 新增/移除：覆盖 topic 匹配、待移除 broker 已不存在、剩余 broker 不足、无待迁移 topic，以及批次失败汇总。
   - RF 调整：保留现有扩缩容选择规则，覆盖确定性、副本数不足和 `replicas`/`log_dirs` 不一致等边界。
   - 执行状态：覆盖 `run=false` 不执行、execute 成功后 verify 完成、execute 报错后远端已启动/已完成/未运行/状态未知，以及 context 取消；每条路径断言 execute 最多调用一次。
   - 测试使用 fake/stub 隔离 Kafka、文件和外部脚本，不连接真实集群、不触发真实迁移。
   - 验收：上述成功、失败及边界场景均有可重复的本地测试；非只读操作不自动重试。

2. **[P1] 保留已确认的 RF 副本选择规则**（已完成：2026-12-08，Asia/Shanghai；规则已确认：2026-12-08，Asia/Shanghai）
   - 按 broker ID 排序选择扩容副本、缩容时保留现有副本前 N 项符合预期。
   - 不调整选择策略；行为测试中保留确定性和容量边界回归覆盖。
   - 验收：现有规则不因后续结构重构而改变。
   - 验证：RF 扩容确定性、缩容保留副本前缀、副本容量不足及 `replicas`/`log_dirs` 不一致测试通过。

3. **[P2] 整理 reassignment 执行状态流**（已完成：2026-12-08，Asia/Shanghai）
   - 在行为测试基线上，拆清计划生成、执行命令、状态核验和等待职责。
   - 保留 context 取消和超时；execute 失败后可查询状态，但不得再次提交写命令。
   - 验收：状态转换可由 fake 脚本输出独立验证；execute 命令最多提交一次。

4. **[P2] 收敛入口的依赖初始化与参数校验**（已完成：2026-12-08，Asia/Shanghai）
   - 先盘点 broker 新增、broker 移除和 RF 调整入口的公共输入：Kafka server 地址、ZooKeeper 地址、topic selector、broker ID 和 RF 值；记录当前校验顺序及错误文本。
   - 将可复用的纯校验集中为小函数（例如 Kafka server 地址解析、ZooKeeper 非空校验、RF 格式解析）；沿用 `matching.Validate` 和 `parseBrokerIDs`，不再复制规则。
   - 保持 `AdminFactory` 与 `TopicAdminFactory` 的类型边界。Admin 创建成功后交给 `withAdmin` 统一关闭；只在能减少重复且不隐藏依赖时抽取生命周期辅助函数，不强行合并不同端口。
   - 用 fake factory 验证参数错误时不会创建 Admin；创建成功后无论后续分析或执行成功、失败，都只关闭一次。
   - 验收：参数校验先于远程连接；资源关闭责任清晰；命令参数、错误语义和执行结果保持兼容。

5. **[P3] 清理 reassignment 遗留代码并同步文档**（已完成：2026-12-08，Asia/Shanghai）
   - 清理无效调试注释和死代码，检查中文文件/函数注释、错误上下文及命令示例是否与实现一致。
   - 按实际代码变化更新 `Documents/go/go学习.md` 和相关设计文档。
   - 验收：源码通过 gofmt；文档中的结构、接口边界和命令行为与实现一致；验证结果如实记录。

本文仅记录静态代码状态。集群操作须在适用的测试环境单独验收。
