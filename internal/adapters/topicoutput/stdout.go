// 本文件通过标准输出展示 topic 概要和 partition 详情。
package topicoutput

import (
	"fmt"
	"sort"

	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/domain/topic"
	"kafka_topic/internal/platform/prettyjson"
)

// Stdout 将 topic 查询结果写入标准输出。
type Stdout struct{}

// PrintTopics 按名称排序输出 topic；detail 为 true 时同时输出 partition 详情。
func (Stdout) PrintTopics(topics map[string]*topic.Topic, detail bool) error {
	formatter := prettyjson.NewFormatter()
	formatter.Indent = 0
	formatter.Newline = ""
	topicNames := make([]string, 0, len(topics))
	for name := range topics {
		topicNames = append(topicNames, name)
	}
	sort.Strings(topicNames)

	for _, name := range topicNames {
		item := topics[name]
		encoded, err := formatter.Marshal(item.ShortTopic)
		if err != nil {
			return fmt.Errorf("格式化 topic %q: %w", name, err)
		}
		fmt.Println(string(encoded))
		if !detail {
			continue
		}
		partitionIDs := make([]int32, 0, len(item.PMs))
		for id := range item.PMs {
			partitionIDs = append(partitionIDs, id)
		}
		sort.Slice(partitionIDs, func(i, j int) bool { return partitionIDs[i] < partitionIDs[j] })
		for _, id := range partitionIDs {
			encoded, err := formatter.Marshal(item.PMs[id])
			if err != nil {
				return fmt.Errorf("格式化 topic %q partition %d: %w", name, id, err)
			}
			fmt.Println(string(encoded))
		}
	}
	return nil
}

// PrintBrokers 按 broker ID 排序并输出 broker 元数据。
func (Stdout) PrintBrokers(brokers []topic.Broker) error {
	ordered := append([]topic.Broker(nil), brokers...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].BrokerID < ordered[j].BrokerID })
	formatter := prettyjson.NewFormatter()
	formatter.Indent = 0
	formatter.Newline = ""
	for _, broker := range ordered {
		encoded, err := formatter.Marshal(broker)
		if err != nil {
			return fmt.Errorf("格式化 broker %d: %w", broker.BrokerID, err)
		}
		fmt.Println(string(encoded))
	}
	return nil
}

// PrintReassignmentSummary 输出目标 broker 列表和受影响 topic 名称。
func (Stdout) PrintReassignmentSummary(availableBrokerIDs string, affectedTopicNames []string) error {
	_, err := fmt.Printf("AvailableBrokers: %s, AffectedTopics: %v\n", availableBrokerIDs, affectedTopicNames)
	return err
}

var _ ports.BrokerOutput = Stdout{}
var _ ports.ReassignmentSummaryOutput = Stdout{}
