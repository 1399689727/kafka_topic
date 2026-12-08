// Package reassignment 查询 broker 元数据并协调 broker 迁移流程。
package reassignment

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/app/topics"
	"kafka_topic/internal/domain/topic"
	"kafka_topic/internal/platform/retry"
)

// QueryBrokersRun 查询并按 broker ID 顺序输出 broker 元数据。
func QueryBrokersRun(ctx context.Context, newAdmin ports.BrokerAdminFactory, output ports.BrokerOutput, kafkaServers string) error {
	if output == nil {
		return fmt.Errorf("broker 输出端口未配置")
	}
	servers, err := parseKafkaServers(kafkaServers)
	if err != nil {
		return err
	}
	return withAdmin(ctx, newAdmin, servers, "创建 Kafka broker 管理客户端", func(admin ports.BrokerAdmin) error {
		ts := &brokerReassignmentContext{operationContextValue: ctx, admin: admin}
		brokers, err := ts.fetchBrokersByID()
		if err != nil {
			return err
		}
		brokerIDs := make([]int32, 0, len(brokers))
		for id := range brokers {
			brokerIDs = append(brokerIDs, id)
		}
		sort.Slice(brokerIDs, func(i, j int) bool { return brokerIDs[i] < brokerIDs[j] })
		orderedBrokers := make([]topic.Broker, 0, len(brokerIDs))
		for _, id := range brokerIDs {
			orderedBrokers = append(orderedBrokers, *brokers[id])
		}
		return output.PrintBrokers(orderedBrokers)
	})
}

// brokerReassignmentOperation 描述 broker 迁移的分析、目标和 topic 计划。
type brokerReassignmentOperation interface {
	analyzeBroker() error
	analyzeInputTopics() error
	getAvailableBrokerIDs() string
	getReassignmentSummaryOutput() ports.ReassignmentSummaryOutput
	getTopicPlans() map[string]topicReassignmentOperation
}

// runTopicReassignments 分析 broker 和 topic 后按名称排序执行计划并汇总失败项。
func runTopicReassignments(ctx context.Context, op brokerReassignmentOperation) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if op.getReassignmentSummaryOutput() == nil {
		return fmt.Errorf("reassignment 摘要输出端口未配置")
	}
	if err := op.analyzeBroker(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := op.analyzeInputTopics(); err != nil {
		return err
	}
	plans := op.getTopicPlans()
	topicNames := make([]string, 0, len(plans))
	for name := range plans {
		topicNames = append(topicNames, name)
	}
	sort.Strings(topicNames)
	if err := op.getReassignmentSummaryOutput().PrintReassignmentSummary(op.getAvailableBrokerIDs(), topicNames); err != nil {
		return fmt.Errorf("输出 reassignment 计划摘要: %w", err)
	}
	var failures []string
	for _, name := range topicNames {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := runTopicReassignment(plans[name]); err != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", name, err))
		}
	}
	if len(failures) != 0 {
		return fmt.Errorf("reassignment 批次失败: %s", strings.Join(failures, "; "))
	}
	return nil
}

// brokerReassignmentContext 保存 broker 管理操作共享的 Kafka 与迁移状态。
type brokerReassignmentContext struct {
	topics.OpTopics                                             // 复用 topic 查询和匹配状态。
	admin                 ports.BrokerAdmin                     // 执行 broker 元数据查询的应用端口。
	availableBrokerIDs    string                                // 可用于副本分配的 broker ID 列表。
	topicPlans            map[string]topicReassignmentOperation // 按 topic 名称索引的迁移计划。
	summaryOutput         ports.ReassignmentSummaryOutput       // reassignment 摘要的输出端口。
	zookeeperAddress      string                                // reassignment 脚本连接的 ZooKeeper 地址。
	reassignmentIO        ports.TopicReassignmentIO             // 脚本执行和计划文件 I/O 接口。
	operationContextValue context.Context                       // 调用方传入的操作上下文。
}

// availableBrokerIDs 返回迁移计划中的目标 broker 列表。
func (dts *brokerReassignmentContext) getAvailableBrokerIDs() string {

	return dts.availableBrokerIDs
}

// topicPlans 返回需要执行 reassignment 的 topic 计划。
func (ts *brokerReassignmentContext) getTopicPlans() map[string]topicReassignmentOperation {

	return ts.topicPlans
}

// getReassignmentSummaryOutput 返回 reassignment 摘要输出端口。
func (ts *brokerReassignmentContext) getReassignmentSummaryOutput() ports.ReassignmentSummaryOutput {
	return ts.summaryOutput
}

// fetchBrokersByID 重试读取 Kafka 集群 broker 元数据，并返回按 ID 索引的领域模型。
func (ts *brokerReassignmentContext) fetchBrokersByID() (brokers map[int32]*topic.Broker, err error) {

	var clusterBrokers []topic.Broker
	err = retry.DoReadOnly(ts.operationContextValue, "查询 Kafka brokers", func() error {
		var callErr error
		clusterBrokers, callErr = ts.admin.DescribeBrokers()
		return callErr
	})
	if err != nil {
		return nil, err
	}
	brokers = make(map[int32]*topic.Broker)
	for _, broker := range clusterBrokers {
		current := broker
		brokers[current.BrokerID] = &current
	}
	return brokers, nil
}

// formatBrokerIDs 按数字顺序将 broker ID 格式化为逗号分隔字符串。
func formatBrokerIDs(brokerIDs []int32) string {
	sort.Slice(brokerIDs, func(i, j int) bool { return brokerIDs[i] < brokerIDs[j] })
	formattedIDs := make([]string, len(brokerIDs))
	for i, brokerID := range brokerIDs {
		formattedIDs[i] = strconv.Itoa(int(brokerID))
	}
	return strings.Join(formattedIDs, ",")
}

// topicRequiresReplicaRepair 判断 topic 是否包含待移除副本且能分配到保留的 broker。
func topicRequiresReplicaRepair(t *topic.Topic, brokersToRemove map[int32]bool, remainingBrokerIDs string) bool {

	// 仅当 topic 的副本列表包含待移除 broker，且剩余 broker 数量足够时才需迁移。
	remainingBrokerCount := 0
	if strings.TrimSpace(remainingBrokerIDs) != "" {
		remainingBrokerCount = len(strings.Split(remainingBrokerIDs, ","))
	}

	for _, pattr := range t.PMs {
		for _, r := range pattr.Replicas {
			_, ok := brokersToRemove[r]
			if ok {
				// 20230214: 排除rf数据量比所有剩下brokers数量大的情况，这种情况生成文件会报错；
				if int(t.ReplicationFactor) <= remainingBrokerCount {
					return true
				}
			}
		}
	}
	return false
}
