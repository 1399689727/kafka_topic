// Package topics 查询 Kafka topic 元数据并执行 topic 管理操作。
package topics

import (
	"context"
	"errors"
	"fmt"
	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/domain/topic"
	"kafka_topic/internal/platform/logger"
	"sort"
	"strconv"
	"strings"
)

// opTopics 描述 topic 变更操作的分析、执行开关和变更步骤。
type opTopics interface {

	// if run
	getIsRun() bool
	// analyze
	analyzeInputTopics(context.Context) error
	// run
	operate(context.Context) error
}

// run 先分析变更目标，仅在 run 开关启用时执行变更。
func run(ctx context.Context, ts opTopics) (err error) {

	if err = ts.analyzeInputTopics(ctx); err != nil {
		return err
	}
	if ts.getIsRun() {
		if err = ts.operate(ctx); err != nil {
			return err
		}
	}
	return nil
}

// closeTopicAdmin 将 Admin 关闭失败附加到操作结果，避免静默丢失资源错误。
func closeTopicAdmin(admin ports.TopicAdmin, operationErr *error) {
	if closeErr := admin.Close(); closeErr != nil {
		if *operationErr == nil {
			*operationErr = fmt.Errorf("关闭 Kafka topic Admin: %w", closeErr)
			return
		}
		*operationErr = fmt.Errorf("%w; 关闭 Kafka topic Admin 失败: %v", *operationErr, closeErr)
	}
}

// parseKafkaServers 清理并校验逗号分隔的 Kafka bootstrap server 地址。
func parseKafkaServers(input string) ([]string, error) {
	parts := strings.Split(input, ",")
	servers := make([]string, 0, len(parts))
	for _, part := range parts {
		server := strings.TrimSpace(part)
		if server == "" {
			return nil, errors.New("Kafka server 地址不能为空")
		}
		servers = append(servers, server)
	}
	return servers, nil
}

type OpTopics struct {
	Topics          // 复用 topic 查询、匹配和输出状态。
	IsRun      bool // 是否执行实际的 topic 变更。
	admin      ports.TopicAdmin
	output     ports.TopicOutput
	topicNames []string // 入口处已校验、去重并排序的精确 topic 名称。
}

// NewOpTopics 创建带有显式 Kafka 与输出依赖的 topic 操作状态。
func NewOpTopics(admin ports.TopicAdmin, output ports.TopicOutput) OpTopics {
	return OpTopics{admin: admin, output: output}
}

// GetAllTopics 使用注入的 topic 管理端口读取集群数据。
func (ts *OpTopics) GetAllTopics(ctx context.Context) error {
	return ts.Topics.GetAllTopics(ctx, ts.admin)
}

// GetPrint 使用注入的输出端口展示 topic 匹配结果。
func (ts *OpTopics) GetPrint() error {
	return ts.Topics.GetPrint(ts.output)
}

// getIsRun 返回 topic 操作是否启用执行模式。
func (ts *OpTopics) getIsRun() bool {
	return ts.IsRun
}

// analyzeInputTopics 读取现有 topic 并精确拆分存在与不存在的名称。
func (ts *OpTopics) analyzeInputTopics(ctx context.Context) error {

	var err error
	if err = ts.GetAllTopics(ctx); err != nil {
		return err
	}
	existTopic := map[string]*topic.Topic{}
	noexistTopic := []string{}

	for _, t := range ts.topicNames {

		if attr, ok := ts.AllTP[t]; ok {
			existTopic[t] = attr
		} else {
			noexistTopic = append(noexistTopic, t)
		}
	}

	sort.Strings(noexistTopic)
	ts.NotExistTP = noexistTopic
	ts.ExistTP = existTopic
	logger.Info("noExistTopics:", ts.NotExistTP)

	if err = ts.GetPrint(); err != nil {
		return err
	}
	return nil
}

type dropTopics struct {
	OpTopics // 通用 topic 操作状态和依赖。
}

// operate 删除所有匹配 topic，并汇总批量操作错误。
func (ts *dropTopics) operate(ctx context.Context) error {
	if len(ts.ExistTP) == 0 {
		return errors.New("没有找到可删除的 topic")
	}
	logger.Info("real drop topics..")
	names := sortedTopicNames(ts.ExistTP)
	var failures []string
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := ts.admin.DeleteTopic(name)
		if errors.Is(err, ports.ErrTopicNotFound) {
			logger.Info("topic 已不存在，按目标状态处理:", name)
			continue
		}
		if err != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", name, err))
			continue
		}
		logger.Info(fmt.Sprintf("drop topic %s success", name))
	}
	return batchError("删除 topic", failures)
}

// DropTopicsRun 校验输入并执行 topic 删除用例。
func DropTopicsRun(ctx context.Context, newAdmin ports.TopicAdminFactory, output ports.TopicOutput, kafkaServers string, topicNames string, isRun bool) (err error) {
	if newAdmin == nil {
		return errors.New("topic Admin 工厂未配置")
	}
	if output == nil {
		return errors.New("topic 输出端口未配置")
	}
	normalizedNames, err := parseExactNames(topicNames)
	if err != nil {
		return err
	}

	ot := &dropTopics{OpTopics: NewOpTopics(nil, output)}
	ot.topicNames = normalizedNames

	servers, err := parseKafkaServers(kafkaServers)
	if err != nil {
		return err
	}
	ot.admin, err = newAdmin(ctx, servers)
	if err != nil {
		return err
	}
	if ot.admin == nil {
		return errors.New("topic Admin 工厂返回空客户端")
	}
	defer closeTopicAdmin(ot.admin, &err)
	ot.InputTopicStr = topicNames
	ot.IsRun = isRun

	return run(ctx, ot)
}

type createTopics struct {
	OpTopics                  // 通用 topic 操作状态和依赖。
	createNumPartitions int32 // 新 topic 的 partition 数量。
	createReplicaFactor int16 // 新 topic 的副本因子。
}

// operate 创建计划中的 topics，并汇总所有失败项。
func (ts *createTopics) operate(ctx context.Context) error {

	topicsToCreate := append([]string(nil), ts.NotExistTP...)
	sort.Strings(topicsToCreate)
	var failures []string
	for _, topic := range topicsToCreate {
		if err := ctx.Err(); err != nil {
			return err
		}

		err := ts.admin.CreateTopic(topic, ts.createNumPartitions, ts.createReplicaFactor)
		if errors.Is(err, ports.ErrTopicAlreadyExists) {
			logger.Info("topic 已存在，按目标状态处理:", topic)
			continue
		}
		if err != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", topic, err))
			continue
		}
	}
	return batchError("创建 topic", failures)
}

// CreateTopicsRun 校验名称、分区和副本参数后执行创建用例。
func CreateTopicsRun(ctx context.Context, newAdmin ports.TopicAdminFactory, output ports.TopicOutput, kafkaServers string, topicNames string, createNumPartition int32, createReplicaFactor int16, isRun bool) (err error) {
	if newAdmin == nil {
		return errors.New("topic Admin 工厂未配置")
	}
	if output == nil {
		return errors.New("topic 输出端口未配置")
	}
	if createNumPartition < 1 {
		return errors.New("分区数必须大于 0")
	}
	if createReplicaFactor < 1 {
		return errors.New("副本数必须大于 0")
	}
	normalizedNames, err := parseExactNames(topicNames)
	if err != nil {
		return err
	}

	ot := &createTopics{OpTopics: NewOpTopics(nil, output)}
	ot.topicNames = normalizedNames

	servers, err := parseKafkaServers(kafkaServers)
	if err != nil {
		return err
	}
	ot.admin, err = newAdmin(ctx, servers)
	if err != nil {
		return err
	}
	if ot.admin == nil {
		return errors.New("topic Admin 工厂返回空客户端")
	}
	defer closeTopicAdmin(ot.admin, &err)

	ot.createNumPartitions = createNumPartition
	ot.createReplicaFactor = createReplicaFactor
	ot.InputTopicStr = topicNames
	ot.IsRun = isRun
	return run(ctx, ot)

}

type modifyTopics struct {
	OpTopics        // 通用 topic 操作状态和依赖。
	attrKey  string // 要修改的 topic 属性名。
	attrVal  string // 要设置的属性值。
}

// operate 修改匹配 topic 的分区数或 retention.ms 配置。
func (ts *modifyTopics) operate(ctx context.Context) error {

	if ts.attrKey == "partition" {

		numPartition, err := strconv.ParseInt(ts.attrVal, 10, 32)
		if err != nil {
			return err
		}
		if numPartition < 1 {
			return errors.New("分区数必须大于 0")
		}
		numPartitionInt32 := int32(numPartition)
		names := sortedTopicNames(ts.ExistTP)
		var failures []string
		for _, name := range names {
			if err := ctx.Err(); err != nil {
				return err
			}
			if numPartitionInt32 <= ts.ExistTP[name].NumPartitions {
				failures = append(failures, fmt.Sprintf("%s: 新分区数必须大于当前分区数 %d", name, ts.ExistTP[name].NumPartitions))
				continue
			}
			err = ts.admin.CreatePartitions(name, numPartitionInt32)
			if err != nil {
				failures = append(failures, fmt.Sprintf("%s: %v", name, err))
			}
		}
		return batchError("修改 topic 分区数", failures)

	} else if ts.attrKey == "retention_ms" {
		retention, err := strconv.ParseInt(ts.attrVal, 10, 64)
		if err != nil || retention < -1 {
			return errors.New("retention_ms 必须是大于等于 -1 的整数")
		}
		value := ts.attrVal
		names := sortedTopicNames(ts.ExistTP)
		var failures []string
		for _, name := range names {
			if err := ctx.Err(); err != nil {
				return err
			}
			err := ts.admin.AlterTopicConfig(name, "retention.ms", value)
			if err != nil {
				failures = append(failures, fmt.Sprintf("%s: %v", name, err))
			}
		}
		return batchError("修改 topic 配置", failures)
	} else {
		return errors.New("only support modify partition num and retention_ms")
	}

}

// ModifyTopicsRun 校验属性参数并执行 topic 修改用例。
func ModifyTopicsRun(ctx context.Context, newAdmin ports.TopicAdminFactory, output ports.TopicOutput, kafkaServers string, topicNames string, modifyTopicAttr string, isRun bool) (err error) {
	if newAdmin == nil {
		return errors.New("topic Admin 工厂未配置")
	}
	if output == nil {
		return errors.New("topic 输出端口未配置")
	}
	normalizedNames, err := parseExactNames(topicNames)
	if err != nil {
		return err
	}
	parts := strings.SplitN(modifyTopicAttr, ":", 2)
	if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
		return errors.New("topic_attr 格式必须为 key:value")
	}
	if parts[0] != "partition" && parts[0] != "retention_ms" {
		return errors.New("仅支持 partition 和 retention_ms")
	}
	if parts[0] == "partition" {
		value, err := strconv.ParseInt(parts[1], 10, 32)
		if err != nil || value < 1 {
			return errors.New("partition 必须是大于 0 的 32 位整数")
		}
	}
	if parts[0] == "retention_ms" {
		value, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || value < -1 {
			return errors.New("retention_ms 必须是大于等于 -1 的整数")
		}
	}

	servers, err := parseKafkaServers(kafkaServers)
	if err != nil {
		return err
	}
	ot := &modifyTopics{OpTopics: NewOpTopics(nil, output)}
	ot.topicNames = normalizedNames
	ot.admin, err = newAdmin(ctx, servers)
	if err != nil {
		return err
	}
	if ot.admin == nil {
		return errors.New("topic Admin 工厂返回空客户端")
	}
	ot.attrKey = strings.TrimSpace(parts[0])
	ot.attrVal = strings.TrimSpace(parts[1])

	ot.IsRun = isRun
	ot.InputTopicStr = topicNames
	defer closeTopicAdmin(ot.admin, &err)
	return run(ctx, ot)

}

// parseExactNames 解析并校验精确 topic 名称列表。
func parseExactNames(input string) ([]string, error) {
	parts := strings.Split(input, ",")
	names := make([]string, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for _, part := range parts {
		name := strings.TrimSpace(part)
		if name == "" {
			return nil, errors.New("topic 名称不能为空")
		}
		if strings.Contains(name, "*") {
			return nil, fmt.Errorf("创建、删除和修改 topic 不支持通配符: %q", name)
		}
		if _, exists := seen[name]; exists {
			continue
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

// sortedTopicNames 返回 map 中排序后的 topic 名称。
func sortedTopicNames(topics map[string]*topic.Topic) []string {
	names := make([]string, 0, len(topics))
	for name := range topics {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// batchError 将批量操作失败项汇总为一条可读错误。
func batchError(operation string, failures []string) error {
	if len(failures) == 0 {
		return nil
	}
	return fmt.Errorf("%s失败: %s", operation, strings.Join(failures, "; "))
}
