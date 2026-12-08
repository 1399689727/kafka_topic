// Package topics 查询 Kafka topic 元数据并执行 topic 管理操作。
package topics

import (
	"context"
	"errors"
	"fmt"
	"github.com/Shopify/sarama"
	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/domain/topic"
	"kafka_topic/internal/platform/logger"
	"kafka_topic/internal/platform/retry"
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

type OpTopics struct {
	Topics
	IsRun bool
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
	topicNames, err := parseExactNames(ts.InputTopicStr)
	if err != nil {
		return err
	}

	existTopic := map[string]*topic.Topic{}
	noexistTopic := []string{}

	for _, t := range topicNames {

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

// operate 为通用 topic 操作提供空实现。
func (ts *OpTopics) operate(context.Context) error {
	return nil
}

type dropTopics struct {
	OpTopics
	planDropTopics map[string]*topic.Topic
}

// operate 删除所有匹配 topic，并汇总批量操作错误。
func (ts *dropTopics) operate(ctx context.Context) error {
	ts.planDropTopics = ts.ExistTP

	if !ts.getIsRun() {
		logger.Info("fake run..")
		return nil
	}
	if len(ts.planDropTopics) == 0 {
		return errors.New("没有找到可删除的 topic")
	}
	logger.Info("real drop topics..")
	names := sortedTopicNames(ts.planDropTopics)
	var failures []string
	for _, name := range names {
		err := retry.Do(ctx, "删除 topic "+name, func() error {
			return ts.AD.DeleteTopic(name)
		})
		if err != nil && strings.Contains(strings.ToLower(err.Error()), "topic with this name not exists") {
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
func DropTopicsRun(ctx context.Context, newAdmin ports.AdminFactory, kafkaServers string, topicNames string, isRun bool) error {
	if _, err := parseExactNames(topicNames); err != nil {
		return err
	}

	var err error
	ot := &dropTopics{}

	servers := strings.Split(kafkaServers, ",")
	ot.AD, err = newAdmin(ctx, servers)
	if err != nil {
		return err
	}
	defer ot.AD.Close()
	ot.InputTopicStr = topicNames
	ot.IsRun = isRun

	return run(ctx, ot)
}

type createTopics struct {
	OpTopics
	planCreateTopics    []string
	createNumPartitions int32
	createReplicaFactor int16
}

// operate 创建计划中的 topics，并汇总所有失败项。
func (ts *createTopics) operate(ctx context.Context) error {

	if !ts.IsRun {
		logger.Info("fake run..")
		return nil
	}
	ts.planCreateTopics = ts.NotExistTP
	d := &sarama.TopicDetail{}
	d.NumPartitions = ts.createNumPartitions
	d.ReplicationFactor = ts.createReplicaFactor
	sort.Strings(ts.planCreateTopics)
	var failures []string
	for _, topic := range ts.planCreateTopics {

		err := retry.Do(ctx, "创建 topic "+topic, func() error {
			return ts.AD.CreateTopic(topic, d, false)
		})
		if err != nil && strings.Contains(strings.ToLower(err.Error()), "topic with this name already exists") {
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
func CreateTopicsRun(ctx context.Context, newAdmin ports.AdminFactory, kafkaServers string, topicNames string, createNumPartition int32, createReplicaFactor int16, isRun bool) error {
	if createNumPartition < 1 {
		return errors.New("分区数必须大于 0")
	}
	if createReplicaFactor < 1 {
		return errors.New("副本数必须大于 0")
	}
	if _, err := parseExactNames(topicNames); err != nil {
		return err
	}

	var err error
	ot := &createTopics{}

	servers := strings.Split(kafkaServers, ",")
	ot.AD, err = newAdmin(ctx, servers)
	if err != nil {
		return err
	}
	defer ot.AD.Close()

	ot.createNumPartitions = createNumPartition
	ot.createReplicaFactor = createReplicaFactor
	ot.InputTopicStr = topicNames
	ot.IsRun = isRun
	return run(ctx, ot)

}

type modifyTopics struct {
	OpTopics
	planModiTopics map[string]*topic.Topic
	attrKey        string
	attrVal        string
}

// operate 修改匹配 topic 的分区数或 retention.ms 配置。
func (ts *modifyTopics) operate(ctx context.Context) error {

	if !ts.getIsRun() {
		logger.Info("fake run..")
		return nil
	}
	ts.planModiTopics = ts.ExistTP

	if ts.attrKey == "partition" {

		numPartition, err := strconv.ParseInt(ts.attrVal, 10, 32)
		if err != nil {
			return err
		}
		if numPartition < 1 {
			return errors.New("分区数必须大于 0")
		}
		numPartitionInt32 := int32(numPartition)
		names := sortedTopicNames(ts.planModiTopics)
		var failures []string
		for _, name := range names {
			if numPartitionInt32 <= ts.planModiTopics[name].NumPartitions {
				failures = append(failures, fmt.Sprintf("%s: 新分区数必须大于当前分区数 %d", name, ts.planModiTopics[name].NumPartitions))
				continue
			}
			err = retry.Do(ctx, "修改 topic 分区数 "+name, func() error {
				return ts.AD.CreatePartitions(name, numPartitionInt32, nil, false)
			})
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
		entries := make(map[string]*string)
		entries["retention.ms"] = &value
		names := sortedTopicNames(ts.planModiTopics)
		var failures []string
		for _, name := range names {
			err := retry.Do(ctx, "修改 topic 配置 "+name, func() error {
				return ts.AD.AlterConfig(sarama.TopicResource, name, entries, false)
			})
			if err != nil {
				failures = append(failures, fmt.Sprintf("%s: %v", name, err))
			}
		}
		return batchError("修改 topic 配置", failures)
	} else {
		return errors.New("only support modify partition num and retention_ms")
	}
	return nil

}

// ModifyTopicsRun 校验属性参数并执行 topic 修改用例。
func ModifyTopicsRun(ctx context.Context, newAdmin ports.AdminFactory, kafkaServers string, topicNames string, modifyTopicAttr string, isRun bool) error {
	if _, err := parseExactNames(topicNames); err != nil {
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

	var err error
	servers := strings.Split(kafkaServers, ",")
	ot := &modifyTopics{}
	ot.AD, err = newAdmin(ctx, servers)
	if err != nil {
		return err
	}
	ot.attrKey = strings.TrimSpace(parts[0])
	ot.attrVal = strings.TrimSpace(parts[1])

	ot.IsRun = isRun
	ot.InputTopicStr = topicNames
	defer ot.AD.Close()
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
