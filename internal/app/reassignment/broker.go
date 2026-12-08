// Package reassignment 查询 broker 元数据并协调 broker 迁移流程。
package reassignment

import (
	"context"
	"fmt"
	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/app/topics"
	"kafka_topic/internal/domain/topic"
	"kafka_topic/internal/platform/prettyjson"
	"kafka_topic/internal/platform/retry"
	"sort"
	"strings"

	"github.com/Shopify/sarama"
)

// QueryBrokersRun 查询并按 broker ID 顺序输出 broker 元数据。
func QueryBrokersRun(ctx context.Context, newAdmin ports.AdminFactory, kafkaServers string) error {

	var err error
	servers := strings.Split(kafkaServers, ",")
	ts := &brokerReassignmentContext{operationContextValue: ctx}
	ts.AD, err = newAdmin(ctx, servers)
	if err != nil {
		return err
	}
	defer ts.AD.Close()

	brokers, err := ts.getAllBrokers()
	if err != nil {
		return err
	}
	brokerIDs := make([]int32, 0, len(brokers))
	for id := range brokers {
		brokerIDs = append(brokerIDs, id)
	}
	sort.Slice(brokerIDs, func(i, j int) bool { return brokerIDs[i] < brokerIDs[j] })
	f := prettyjson.NewFormatter()
	f.Indent = 0
	f.Newline = ""
	for _, id := range brokerIDs {
		encoded, err := f.Marshal(brokers[id])
		if err != nil {
			return fmt.Errorf("format broker %d: %w", id, err)
		}
		fmt.Println(string(encoded))
	}
	return nil
}

// brokerReassignmentOperation 描述 broker 迁移的分析、目标和 topic 计划。
type brokerReassignmentOperation interface {
	analyzeBroker() error
	analyzeInputTopics() error
	getAvailableBrokerIDs() string
	getTopicPlans() map[string]topicReassignmentOperation
}

// runTopicReassignments 分析 broker 和 topic 后按名称排序执行计划并汇总失败项。
func runTopicReassignments(ctx context.Context, op brokerReassignmentOperation) error {
	if err := ctx.Err(); err != nil {
		return err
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
	fmt.Printf("AvailableBrokers: %s, AffectedTopics: %v\n", op.getAvailableBrokerIDs(), topicNames)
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
	topics.OpTopics
	availableBrokerIDs    string                                // 剩余的brokers
	topicPlans            map[string]topicReassignmentOperation // 需要迁移的topics
	zookeeperAddress      string
	reassignmentIO        ports.TopicReassignmentIO
	operationContextValue context.Context
}

// availableBrokerIDs 返回迁移计划中的目标 broker 列表。
func (dts *brokerReassignmentContext) getAvailableBrokerIDs() string {

	return dts.availableBrokerIDs
}

// topicPlans 返回需要执行 reassignment 的 topic 计划。
func (ts *brokerReassignmentContext) getTopicPlans() map[string]topicReassignmentOperation {

	return ts.topicPlans
}

// getAllBrokers 重试读取 Kafka 集群 broker 元数据并转换为领域模型。
func (ts *brokerReassignmentContext) getAllBrokers() (brokers map[int32]*topic.Broker, err error) {

	var clusterBrokers []*sarama.Broker
	err = retry.Do(ts.operationContextValue, "查询 Kafka brokers", func() error {
		var callErr error
		clusterBrokers, _, callErr = ts.AD.DescribeCluster()
		return callErr
	})
	brokers = make(map[int32]*topic.Broker)
	for _, x := range clusterBrokers {
		b := &topic.Broker{}
		b.BrokerID = x.ID()
		b.Rack = x.Rack()
		b.Addr = x.Addr()
		brokers[b.BrokerID] = b
	}
	return brokers, err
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
