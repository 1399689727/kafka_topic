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
	"sort"
	"strconv"
	"strings"
)

// topicRFAdjustment 保存 RF 调整所需的 broker、topic 和目标副本因子。
type topicRFAdjustment struct {
	brokerReassignmentContext
	matchingTopics map[string]*topic.Topic
	brokers        map[int32]*topic.Broker
	newRF          int16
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
	// rf.AllTP = topicsWithDifferentRF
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
	rf.brokers, err = rf.getAllBrokers()
	if err != nil {
		return err
	}
	// 所有当前 broker 都可参与副本分配。
	brokerIDs := make([]int32, 0, len(rf.brokers))
	for brokerID := range rf.brokers {
		brokerIDs = append(brokerIDs, brokerID)
	}
	sort.Slice(brokerIDs, func(i, j int) bool { return brokerIDs[i] < brokerIDs[j] })
	leftBrokers := make([]string, 0, len(brokerIDs))
	for _, id := range brokerIDs {
		leftBrokers = append(leftBrokers, strconv.Itoa(int(id)))
	}
	rf.availableBrokerIDs = strings.Join(leftBrokers, ",")

	return nil
}

// AdjustTopicsRFRun 校验目标 RF 参数并调整指定 topic 的副本因子。
func AdjustTopicsRFRun(ctx context.Context, newAdmin ports.AdminFactory, reassignmentIO ports.TopicReassignmentIO, kafkaServers string, zookeeperServers string, topicSelector string, rfSpec string, isRun bool) error {

	// 当前 RF 参数格式为 rf:<数量>。
	parts := strings.SplitN(rfSpec, ":", 2)
	if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
		return errors.New("修改参数格式必须为 key:value")
	}
	specKey := strings.TrimSpace(parts[0])
	specValue := strings.TrimSpace(parts[1])
	if specKey != "rf" {
		return errors.New("not support key: " + specKey)
	}
	targetRF, err := strconv.ParseInt(specValue, 10, 16)
	if err != nil || targetRF < 2 {
		return errors.New("new_rf must be an integer between 2 and 32767")
	}
	if err := matching.Validate(topicSelector); err != nil {
		return err
	}

	servers := strings.Split(kafkaServers, ",")
	admin, err := newAdmin(ctx, servers)
	if err != nil {
		return err
	}
	defer admin.Close()

	if specKey == "rf" {

		op := &topicRFAdjustment{brokerReassignmentContext: brokerReassignmentContext{operationContextValue: ctx}}
		op.AD = admin
		targetRFValue := int16(targetRF)

		op.zookeeperAddress = zookeeperServers
		op.reassignmentIO = reassignmentIO
		op.IsRun = isRun
		op.newRF = targetRFValue
		op.InputTopicStr = topicSelector

		if err = runTopicReassignments(ctx, op); err != nil {
			return err
		}

	} else {
		return errors.New("not support key: " + specKey)
	}
	return nil
}
