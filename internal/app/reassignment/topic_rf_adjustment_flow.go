// Package reassignment 编排 topic 副本因子调整。
package reassignment

import (
	"context"
	"errors"
	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/app/topics"
	"kafka_topic/internal/domain/topic"
	"kafka_topic/internal/platform/logger"
	"kafka_topic/internal/platform/matching"
	"strconv"
	"strings"
)

// topicRFAdjustment 保存 RF 调整所需的 broker、topic 和目标副本因子。
type topicRFAdjustment struct {
	brokerReassignmentContext                         // broker 查询结果和 topic reassignment 共享状态。
	matchingTopics            map[string]*topic.Topic // RF 与目标值不同且符合选择条件的 topic。
	brokers                   map[int32]*topic.Broker // 按 broker ID 索引的集群 broker 信息。
	newRF                     int16                   // 目标副本因子。
}

// analyzeInputTopics 筛选 RF 不同于目标值的 topics 并构造调整计划。
func (rf *topicRFAdjustment) analyzeInputTopics() error {

	var err error
	// 先筛出 RF 不同于目标值的 topic，再生成调整计划。
	if err := rf.GetAllTopics(rf.operationContextValue); err != nil {
		return err
	}
	// 只对 RF 与目标值不同的 topic 生成计划。
	topicsWithDifferentRF := map[string]*topic.Topic{}
	for t, attr := range rf.AllTP {
		if attr.ReplicationFactor != rf.newRF {
			topicsWithDifferentRF[t] = attr
		}
	}
	// 保留筛选结果供 topic 匹配使用。
	rf.matchingTopics = topicsWithDifferentRF
	rf.ExistTP, err = topics.FuzzySearch(rf.InputTopicStr, rf.matchingTopics)
	if err != nil {
		return err
	}
	logger.Info("noExistTopics:", rf.NotExistTP)
	logger.Info("ExistTP:", rf.ExistTP)

	topicPlans := map[string]topicReassignmentOperation{}
	for t, attr := range rf.ExistTP {
		op := &topicRFPlan{}
		op.operationContextValue = rf.operationContextValue
		op.Topic = *attr
		op.zookeeperAddress = rf.zookeeperAddress
		op.runEnabled = rf.IsRun
		op.availableBrokerIDs = rf.availableBrokerIDs
		op.newRF = rf.newRF
		op.brokers = rf.brokers
		op.reassignmentIO = rf.reassignmentIO
		topicPlans[t] = op
	}
	// 保存筛选后的 topic 调整计划。
	rf.topicPlans = topicPlans

	if err = rf.GetPrint(); err != nil {
		return err
	}

	return nil
}

// analyzeBroker 读取 broker 列表并按 ID 排序构造扩容目标集合。
func (rf *topicRFAdjustment) analyzeBroker() error {

	var err error
	rf.brokers, err = rf.fetchBrokersByID()
	if err != nil {
		return err
	}
	brokerIDs := make([]int32, 0, len(rf.brokers))
	for brokerID := range rf.brokers {
		brokerIDs = append(brokerIDs, brokerID)
	}
	rf.availableBrokerIDs = formatBrokerIDs(brokerIDs)

	return nil
}

// AdjustTopicsRFRun 校验目标 RF 参数并调整指定 topic 的副本因子。
func AdjustTopicsRFRun(ctx context.Context, newAdmin ports.BrokerAdminFactory, newTopicAdmin ports.TopicAdminFactory, output ports.TopicOutput, summaryOutput ports.ReassignmentSummaryOutput, reassignmentIO ports.TopicReassignmentIO, kafkaServers string, zookeeperServers string, topicSelector string, rfSpec string, isRun bool) error {
	if output == nil {
		return errors.New("topic 输出端口未配置")
	}
	if summaryOutput == nil {
		return errors.New("reassignment 摘要输出端口未配置")
	}
	targetRF, err := parseTargetRF(rfSpec)
	if err != nil {
		return err
	}
	if err := matching.Validate(topicSelector); err != nil {
		return err
	}
	zookeeperAddress, err := validateZooKeeperAddress(zookeeperServers)
	if err != nil {
		return err
	}
	servers, err := parseKafkaServers(kafkaServers)
	if err != nil {
		return err
	}
	return withAdmin(ctx, newAdmin, servers, "创建 Kafka broker 管理客户端", func(admin ports.BrokerAdmin) error {
		return withAdmin(ctx, newTopicAdmin, servers, "创建 Kafka topic 管理客户端", func(topicAdmin ports.TopicAdmin) error {
			op := &topicRFAdjustment{brokerReassignmentContext: brokerReassignmentContext{
				admin:                 admin,
				operationContextValue: ctx,
				summaryOutput:         summaryOutput,
			}}
			op.OpTopics = topics.NewOpTopics(topicAdmin, output)
			op.zookeeperAddress = zookeeperAddress
			op.reassignmentIO = reassignmentIO
			op.IsRun = isRun
			op.newRF = targetRF
			op.InputTopicStr = topicSelector
			return runTopicReassignments(ctx, op)
		})
	})
}

// parseTargetRF 解析 rf:<数量> 格式并校验目标副本因子范围。
func parseTargetRF(rfSpec string) (int16, error) {
	parts := strings.SplitN(rfSpec, ":", 2)
	if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
		return 0, errors.New("修改参数格式必须为 key:value")
	}
	specKey := strings.TrimSpace(parts[0])
	if specKey != "rf" {
		return 0, errors.New("not support key: " + specKey)
	}
	targetRF, err := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 16)
	if err != nil || targetRF < 2 {
		return 0, errors.New("new_rf must be an integer between 2 and 32767")
	}
	return int16(targetRF), nil
}
