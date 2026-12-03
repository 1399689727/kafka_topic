// Package reassignment 查询 broker 元数据并协调 broker 迁移流程。
package reassignment

import (
	"context"
	"fmt"
	"github.com/Shopify/sarama"
	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/app/topics"
	"kafka_topic/internal/domain/topic"
	"kafka_topic/internal/platform/prettyjson"
	"kafka_topic/internal/platform/retry"
	"sort"
	"strings"
)

// QueryBrokersRun 查询并按 broker ID 顺序输出 broker 元数据。
func QueryBrokersRun(newAdmin ports.AdminFactory, kafka_servers string) error {

	var err error
	servers := strings.Split(kafka_servers, ",")
	ts := &OperateBrokers{}
	ts.AD, err = newAdmin(servers)
	if err != nil {
		return err
	}
	defer ts.AD.Close()

	brokers, err := ts.GetAllBrokers()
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

// OpBrokerInterface 描述 broker 迁移的分析、目标和 topic 计划。
type OpBrokerInterface interface {
	AnalyzeBroker() error
	AnalyzeInputTopics() error
	getLeftBrokers() string
	getPlanMoveTopics() map[string]OpTopicInterface
}

// Run 分析 broker 和 topic 后按名称排序执行迁移计划并汇总所有失败项。
func Run(op OpBrokerInterface) error {
	if err := op.AnalyzeBroker(); err != nil {
		return err
	}
	if err := op.AnalyzeInputTopics(); err != nil {
		return err
	}
	plans := op.getPlanMoveTopics()
	topicNames := make([]string, 0, len(plans))
	for name := range plans {
		topicNames = append(topicNames, name)
	}
	sort.Strings(topicNames)
	fmt.Printf("AvailableBrokers: %s, AffectedTopics: %v\n", op.getLeftBrokers(), topicNames)
	var failures []string
	for _, name := range topicNames {
		if err := OpRun(plans[name]); err != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", name, err))
		}
	}
	if len(failures) != 0 {
		return fmt.Errorf("reassignment 批次失败: %s", strings.Join(failures, "; "))
	}
	return nil
}

// OperateBrokers 保存 broker 管理操作共享的 Kafka 与迁移状态。
type OperateBrokers struct {
	topics.OpTopics
	LeftBrokers    string                      // 剩余的brokers
	PlanMoveTopics map[string]OpTopicInterface // 需要迁移的topics
	ZkAddr         string
	IO             ports.ReassignmentIO
}

// AnalyzeBroker 为通用 broker 操作提供空实现。
func (dts *OperateBrokers) AnalyzeBroker() error {
	return nil
}

// AnalyzeInputTopics 为通用 broker 操作提供空 topic 分析实现。
func (ts *OperateBrokers) AnalyzeInputTopics() error {
	return nil
}

// getLeftBrokers 返回迁移计划中的目标 broker 列表。
func (dts *OperateBrokers) getLeftBrokers() string {

	return dts.LeftBrokers
}

// getPlanMoveTopics 返回需要执行 reassignment 的 topic 计划。
func (ts *OperateBrokers) getPlanMoveTopics() map[string]OpTopicInterface {

	return ts.PlanMoveTopics
}

// GetAllBrokers 重试读取 Kafka 集群 broker 元数据并转换为领域模型。
func (ts *OperateBrokers) GetAllBrokers() (brokers map[int32]*topic.Broker, err error) {

	var _brokers []*sarama.Broker
	err = retry.Do(context.Background(), "查询 Kafka brokers", func() error {
		var callErr error
		_brokers, _, callErr = ts.AD.DescribeCluster()
		return callErr
	})
	brokers = make(map[int32]*topic.Broker)
	for _, x := range _brokers {
		b := &topic.Broker{}
		b.BrokerID = x.ID()
		b.Rack = x.Rack()
		b.Addr = x.Addr()
		brokers[b.BrokerID] = b
	}
	return brokers, err
}

// GetIsRun 返回 broker 操作是否启用执行模式。
func (dts *OperateBrokers) GetIsRun() bool {

	return dts.IsRun
}

// isMove 判断 topic 是否包含待删除副本且能分配到剩余 broker。
func isMove(t *topic.Topic, delete_brokers map[int32]bool, left_brokers string) bool {

	// DeleteBrokers：
	// 已经存在的broker true
	// 不存在的broker，但是发现topic里面存在不存在的broker，需要修复
	left_broker_count := 0
	if strings.TrimSpace(left_brokers) != "" {
		left_broker_count = len(strings.Split(left_brokers, ","))
	}

	for _, pattr := range t.PMs {
		for _, r := range pattr.Replicas {
			_, ok := delete_brokers[r]
			if ok {
				// 20230214: 排除rf数据量比所有剩下brokers数量大的情况，这种情况生成文件会报错；
				if int(t.ReplicationFactor) <= left_broker_count {
					return true
				}
			}
		}
	}
	return false
}
