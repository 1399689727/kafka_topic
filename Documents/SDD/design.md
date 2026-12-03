# 技术设计：重构后实现

## 1. 组件关系

```text
main.go
├── topics/          topic 查询、匹配和管理
├── topics_reassign/ broker 集合分析与迁移编排
│   └── topic/       reassignment 计划、文件和脚本适配
├── cg/              consumer group 查询
├── matching/        共享精确名称与 * 通配匹配
├── kafkaclient/     Sarama Admin 配置和创建
├── retry/           远程操作一次重试策略
└── logger/ prettyjson
```

## 2. 关键边界

- `main.go` 负责 Kingpin 参数分派，保留现有命令名与参数。
- `topics/` 校验 topic 输入、读取元数据并执行 create/delete/partition/retention 操作；集合和错误按名称稳定处理。
- `topics_reassign/` 保留 add broker 使用全部 broker、drop broker 排除目标 broker并筛选受影响 topic 的现有策略。
- `topic/` 将脚本进程封装为 `exec.CommandContext` 参数调用；生成计划时解析 JSON，不依赖固定输出行数；RF 扩容按排序 broker ID 选择。
- `cg/` 复用单个 Admin 实例，先处理 group 列表错误，无匹配时不请求详情。
- `matching/` 将普通字符按字面精确匹配，仅 `*` 表示通配符，并对结果排序。
- `kafkaclient/` 集中配置 Sarama 超时、可选 TLS/SASL 和 Admin 创建；认证值不写入日志。
- `retry/` 远程操作失败后等待 3 秒，再尝试一次，第二次失败返回带操作上下文的错误。

## 3. reassignment 生命周期

1. 校验 Kafka/ZooKeeper 地址、topic/broker/RF 输入，然后创建 Kafka Admin。
2. 读取 broker/topic 数据并生成稳定排序的迁移对象。
3. 使用 Kafka shell 的 `--generate` 生成目标计划，从输出提取 JSON 并验证结构。
4. 写出 `topic_<topic>.json` 与 `topic_new_<topic>.json`。默认在当前目录，可用 `KAFKA_REASSIGN_PLAN_DIR` 指定目录；同名文件覆盖。
5. `--run=false` 时仅生成文件；`--run=true` 时执行 `--execute`，再每 5 秒调用 `--verify`。
6. verify 总时限固定为 10 分钟；完成、运行中、未知状态和脚本错误分别处理。进程均有 context 约束且不经 shell 拼接。

脚本默认为 `./kafka-reassign-partitions.sh`，可用 `KAFKA_REASSIGN_SCRIPT` 配置。verify 超时无法在未知状态下安全重试执行，因此明确返回超时错误。

## 4. Kafka 客户端配置

Sarama 连接、读写和 Admin 操作设置显式超时。客户端建立及远程读取使用统一的 3 秒后重试一次策略。可选环境变量包括 TLS 启用标记、CA、客户端证书/私钥、服务端名称，以及 SASL PLAIN 用户名/密码；未配置时保持未启用认证的兼容行为。

## 5. 计划文件与输出

计划内容在写盘前按 topic、partition 排序；broker、topic、partition、group/member 查询输出也稳定排序。写盘使用截断覆盖，不自动清理旧文件。默认 `--run=false` 仍会写计划文件，此行为与原命令保持兼容。

## 6. 本地验证边界

单元测试覆盖共享匹配、精确名称校验、批量错误聚合、RF 计划边界、verify 状态解析和 10 分钟硬上限。本地验证不访问 Kafka/ZooKeeper；真实 Kafka 版本、认证配置及外部脚本兼容仍需测试集群验收。
