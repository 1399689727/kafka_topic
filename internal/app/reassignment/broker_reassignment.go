// Package reassignment 编排 broker 迁移及其 topic 计划。
package reassignment

import (
	"context"
	"errors"
	"fmt"
	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/app/topics"
	"kafka_topic/internal/domain/topic"
	"kafka_topic/internal/platform/logger"
	"kafka_topic/internal/platform/matching"
	"sort"
	"strconv"
	"strings"
)

// topicReplicaRebalanceAfterBrokerAddition 保存新增 broker 后重平衡 topic 副本所需状态。
type topicReplicaRebalanceAfterBrokerAddition struct {
	brokerReassignmentContext
}

// analyzeInputTopics 按输入的 topic 精确或通配匹配结果构造迁移计划。
func (ab *topicReplicaRebalanceAfterBrokerAddition) analyzeInputTopics() error {

	var err error
	if err = ab.GetAllTopics(ab.operationContextValue); err != nil {
		return err
	}
	if ab.InputTopicStr == "*" {
		ab.ExistTP = ab.AllTP
	} else {
		ab.ExistTP, err = topics.FuzzySearch(ab.InputTopicStr, ab.AllTP)
		if err != nil {
			return err
		}
	}
	logger.Info("noExistTopics:", ab.NotExistTP)

	// in_topics存在的topics，都需要参与生成迁移计划；
	topicPlans := map[string]topicReassignmentOperation{}
	for t, attr := range ab.ExistTP {
		op := &topicReassignment{Topic: *attr, reassignmentIO: ab.reassignmentIO, operationContextValue: ab.operationContextValue}
		op.zookeeperAddress = ab.zookeeperAddress
		op.runEnabled = ab.IsRun
		op.availableBrokerIDs = ab.availableBrokerIDs
		topicPlans[t] = op
	}

	ab.topicPlans = topicPlans
	return nil

}

// analyzeBroker 读取所有 broker 并按 ID 排序构造目标列表。
func (ab *topicReplicaRebalanceAfterBrokerAddition) analyzeBroker() error {
	// 所有的brokers都可用
	// 哪些topics需要迁移，可支持部分/全量topic
	brokers, err := ab.getAllBrokers()
	if err != nil {
		return err
	}
	brokerIDs := make([]int32, 0, len(brokers))
	for b, _ := range brokers {
		brokerIDs = append(brokerIDs, b)
	}
	sort.Slice(brokerIDs, func(i, j int) bool { return brokerIDs[i] < brokerIDs[j] })
	leftBrokers := make([]string, 0, len(brokerIDs))
	for _, brokerID := range brokerIDs {
		leftBrokers = append(leftBrokers, strconv.Itoa(int(brokerID)))
	}
	// 所有的brokers都可用；
	ab.availableBrokerIDs = strings.Join(leftBrokers, ",")

	return nil
}

// RebalanceTopicReplicasAfterBrokerAdditionRun 校验参数并重平衡新增 broker 后的 topic 副本。
func RebalanceTopicReplicasAfterBrokerAdditionRun(ctx context.Context, newAdmin ports.AdminFactory, reassignmentIO ports.TopicReassignmentIO, kafkaServers string, topicsToRebalance string, zookeeperServers string, isRun bool) error {
	if err := matching.Validate(topicsToRebalance); err != nil {
		return err
	}
	if strings.TrimSpace(zookeeperServers) == "" {
		return errors.New("zookeeper server 地址不能为空")
	}

	var err error
	servers := strings.Split(kafkaServers, ",")
	db := &topicReplicaRebalanceAfterBrokerAddition{brokerReassignmentContext: brokerReassignmentContext{operationContextValue: ctx}}
	db.AD, err = newAdmin(ctx, servers)
	if err != nil {
		logger.Error(err.Error())
		return err
	}

	defer db.AD.Close()
	db.zookeeperAddress = zookeeperServers
	db.reassignmentIO = reassignmentIO
	db.IsRun = isRun
	db.InputTopicStr = topicsToRebalance

	err = runTopicReassignments(ctx, db)
	if err != nil {
		return err
	}
	return nil

}

// topicReplicaRepairForBrokerRemoval 保存移除 broker 时修复 topic 副本所需状态。
type topicReplicaRepairForBrokerRemoval struct {
	brokerReassignmentContext
	brokerIDsToRemove string
	brokersToRemove   map[int32]bool
}

// analyzeBroker 解析待删除 broker 并计算剩余目标 broker 列表。
func (db *topicReplicaRepairForBrokerRemoval) analyzeBroker() (err error) {

	// 输入删除的brokers，计算可用的broker(all brokers - delete broker)
	// 获取需要调整的topics(包含delete broker的topics)
	brokers, err := db.getAllBrokers()
	if err != nil {
		return err
	}
	// 获取真实存在的待删除brokers map
	brokersToRemove := map[int32]bool{}
	remainingBrokers := []string{}
	deleteBrokerIDs, err := parseBrokerIDs(db.brokerIDsToRemove)
	if err != nil {
		return err
	}
	for _, brokerID := range deleteBrokerIDs {
		_, ok := brokers[brokerID]
		// 当前存在的brokers被删除
		if ok {
			brokersToRemove[brokerID] = true
		} else {
			// 20230215 bug fix，修复broker已经删掉，但是topics里面存在的；
			brokersToRemove[brokerID] = false
		}

	}
	// 映射值表示待移除 broker 当前是否仍存在于集群中。
	db.brokersToRemove = brokersToRemove
	logger.Info("brokers_to_remove:", brokersToRemove)

	// 获取计划保留的brokers slice
	leftBrokerIDs := make([]int32, 0, len(brokers))
	for id := range brokers {
		_, ok := db.brokersToRemove[id]
		if !ok {
			leftBrokerIDs = append(leftBrokerIDs, id)
		}
	}
	sort.Slice(leftBrokerIDs, func(i, j int) bool { return leftBrokerIDs[i] < leftBrokerIDs[j] })
	if len(leftBrokerIDs) == 0 {
		return errors.New("至少需要保留一个 broker 才能迁移 topic 副本")
	}
	for _, id := range leftBrokerIDs {
		remainingBrokers = append(remainingBrokers, strconv.Itoa(int(id)))
	}
	// 已经存在的broker
	db.availableBrokerIDs = strings.Join(remainingBrokers, ",")

	return nil

}

// analyzeInputTopics 筛选包含待删除副本且可迁移的 topics。
func (db *topicReplicaRepairForBrokerRemoval) analyzeInputTopics() error {

	var err error
	if err = db.GetAllTopics(db.operationContextValue); err != nil {
		return err
	}

	if db.InputTopicStr == "*" {
		db.ExistTP = db.AllTP
	} else {
		return errors.New("drop broker currently requires '*' as the topic selector")
	}

	logger.Info("noExistTopics:", db.NotExistTP)
	//if err = db.GetPrint(); err != nil {
	//	return err
	//}
	// 获取需要迁移的topics；
	topicsToRepair := map[string]*topic.Topic{}
	for name, t := range db.ExistTP {
		if topicRequiresReplicaRepair(t, db.brokersToRemove, db.availableBrokerIDs) {
			topicsToRepair[name] = t
		}
	}
	//logrus.Debug("topicsToRepair:", topicsToRepair)
	// 只为包含待移除副本且剩余 broker 数量足够的 topic 创建计划。
	topicPlans := map[string]topicReassignmentOperation{}
	for t, attr := range topicsToRepair {
		op := &topicReassignment{Topic: *attr, reassignmentIO: db.reassignmentIO, operationContextValue: db.operationContextValue}
		op.zookeeperAddress = db.zookeeperAddress
		op.runEnabled = db.IsRun
		op.availableBrokerIDs = db.availableBrokerIDs
		topicPlans[t] = op
	}
	db.topicPlans = topicPlans
	logger.Info("topicPlans:", db.topicPlans)
	return nil
}

// RepairTopicReplicasForBrokerRemovalRun 校验参数并修复 broker 移除后的 topic 副本分配。
func RepairTopicReplicasForBrokerRemovalRun(ctx context.Context, newAdmin ports.AdminFactory, reassignmentIO ports.TopicReassignmentIO, kafkaServers string, brokerIDsToRemove string, zookeeperServers string, isRun bool) error {
	if _, err := parseBrokerIDs(brokerIDsToRemove); err != nil {
		return err
	}
	if strings.TrimSpace(zookeeperServers) == "" {
		return errors.New("zookeeper server 地址不能为空")
	}

	var err error
	servers := strings.Split(kafkaServers, ",")
	db := &topicReplicaRepairForBrokerRemoval{brokerReassignmentContext: brokerReassignmentContext{operationContextValue: ctx}}
	db.AD, err = newAdmin(ctx, servers)
	if err != nil {
		return err
	}

	defer db.AD.Close()
	db.zookeeperAddress = zookeeperServers
	db.reassignmentIO = reassignmentIO
	db.IsRun = isRun
	db.brokerIDsToRemove = brokerIDsToRemove
	db.InputTopicStr = "*"
	if err = runTopicReassignments(ctx, db); err != nil {
		return err
	}
	return nil

}

// parseBrokerIDs 解析逗号分隔的 broker ID，并校验范围、空项和重复项。
func parseBrokerIDs(input string) ([]int32, error) {
	parts := strings.Split(input, ",")
	ids := make([]int32, 0, len(parts))
	seen := make(map[int32]struct{}, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, errors.New("broker ID 不能为空")
		}
		value, err := strconv.ParseInt(part, 10, 32)
		if err != nil || value < 0 {
			return nil, fmt.Errorf("无效 broker ID %q", part)
		}
		id := int32(value)
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}
