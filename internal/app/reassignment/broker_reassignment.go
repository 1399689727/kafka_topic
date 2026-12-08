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
	brokerReassignmentContext // broker 查询结果和 topic reassignment 共享状态。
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
	brokers, err := ab.fetchBrokersByID()
	if err != nil {
		return err
	}
	brokerIDs := make([]int32, 0, len(brokers))
	for brokerID := range brokers {
		brokerIDs = append(brokerIDs, brokerID)
	}
	ab.availableBrokerIDs = formatBrokerIDs(brokerIDs)

	return nil
}

// RebalanceTopicReplicasAfterBrokerAdditionRun 校验参数并重平衡新增 broker 后的 topic 副本。
func RebalanceTopicReplicasAfterBrokerAdditionRun(ctx context.Context, newAdmin ports.BrokerAdminFactory, newTopicAdmin ports.TopicAdminFactory, output ports.TopicOutput, summaryOutput ports.ReassignmentSummaryOutput, reassignmentIO ports.TopicReassignmentIO, kafkaServers string, topicsToRebalance string, zookeeperServers string, isRun bool) error {
	if output == nil {
		return fmt.Errorf("topic 输出端口未配置")
	}
	if summaryOutput == nil {
		return fmt.Errorf("reassignment 摘要输出端口未配置")
	}
	if err := matching.Validate(topicsToRebalance); err != nil {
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
			db := &topicReplicaRebalanceAfterBrokerAddition{brokerReassignmentContext: brokerReassignmentContext{
				admin:                 admin,
				operationContextValue: ctx,
				summaryOutput:         summaryOutput,
			}}
			db.OpTopics = topics.NewOpTopics(topicAdmin, output)
			db.zookeeperAddress = zookeeperAddress
			db.reassignmentIO = reassignmentIO
			db.IsRun = isRun
			db.InputTopicStr = topicsToRebalance
			return runTopicReassignments(ctx, db)
		})
	})
}

// topicReplicaRepairForBrokerRemoval 保存移除 broker 时修复 topic 副本所需状态。
type topicReplicaRepairForBrokerRemoval struct {
	brokerReassignmentContext                // broker 查询结果和 topic reassignment 共享状态。
	brokerIDsToRemove         []int32        // 调用方指定的待移除 broker ID 列表。
	brokersToRemove           map[int32]bool // 待移除 broker ID 到当前是否仍存在的映射。
}

// analyzeBroker 解析待删除 broker 并计算剩余目标 broker 列表。
func (db *topicReplicaRepairForBrokerRemoval) analyzeBroker() (err error) {

	// 输入删除的brokers，计算可用的broker(all brokers - delete broker)
	// 获取需要调整的topics(包含delete broker的topics)
	brokers, err := db.fetchBrokersByID()
	if err != nil {
		return err
	}
	// 获取真实存在的待删除brokers map
	brokersToRemove := map[int32]bool{}
	for _, brokerID := range db.brokerIDsToRemove {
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
	remainingBrokerIDs := make([]int32, 0, len(brokers))
	for id := range brokers {
		_, ok := db.brokersToRemove[id]
		if !ok {
			remainingBrokerIDs = append(remainingBrokerIDs, id)
		}
	}
	if len(remainingBrokerIDs) == 0 {
		return errors.New("至少需要保留一个 broker 才能迁移 topic 副本")
	}
	db.availableBrokerIDs = formatBrokerIDs(remainingBrokerIDs)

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
	// 获取需要迁移的topics；
	topicsToRepair := map[string]*topic.Topic{}
	for name, t := range db.ExistTP {
		if topicRequiresReplicaRepair(t, db.brokersToRemove, db.availableBrokerIDs) {
			topicsToRepair[name] = t
		}
	}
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
func RepairTopicReplicasForBrokerRemovalRun(ctx context.Context, newAdmin ports.BrokerAdminFactory, newTopicAdmin ports.TopicAdminFactory, output ports.TopicOutput, summaryOutput ports.ReassignmentSummaryOutput, reassignmentIO ports.TopicReassignmentIO, kafkaServers string, brokerIDsToRemove string, zookeeperServers string, isRun bool) error {
	if output == nil {
		return fmt.Errorf("topic 输出端口未配置")
	}
	if summaryOutput == nil {
		return fmt.Errorf("reassignment 摘要输出端口未配置")
	}
	deleteBrokerIDs, err := parseBrokerIDs(brokerIDsToRemove)
	if err != nil {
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
			db := &topicReplicaRepairForBrokerRemoval{
				brokerReassignmentContext: brokerReassignmentContext{
					admin:                 admin,
					operationContextValue: ctx,
					summaryOutput:         summaryOutput,
				},
				brokerIDsToRemove: deleteBrokerIDs,
			}
			db.OpTopics = topics.NewOpTopics(topicAdmin, output)
			db.zookeeperAddress = zookeeperAddress
			db.reassignmentIO = reassignmentIO
			db.IsRun = isRun
			db.InputTopicStr = "*"
			return runTopicReassignments(ctx, db)
		})
	})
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
