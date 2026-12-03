// Package topics 查询 Kafka topic 元数据并执行 topic 管理操作。
package topics

import (
	"context"
	"fmt"
	"github.com/Shopify/sarama"
	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/domain/topic"
	"kafka_topic/internal/platform/logger"
	"kafka_topic/internal/platform/matching"
	"kafka_topic/internal/platform/prettyjson"
	"kafka_topic/internal/platform/retry"
	"sort"
	"strings"
)

// Topics 保存 topic 查询所需的 Admin 客户端、匹配条件和结果。
type Topics struct {
	AD            sarama.ClusterAdmin
	AllTP         map[string]*topic.Topic
	InputTopicStr string                  // 希望输入的修改
	ExistTP       map[string]*topic.Topic // 希望输入的修改中，哪些是存在的
	NotExistTP    []string                // 希望输入的修改中，哪些是不存在的
	IsDetail      bool
}

// GetAllTopics 读取 topic 概要和各 partition 的元数据。
func (ts *Topics) GetAllTopics() error {

	all_topics := map[string]*topic.Topic{}
	//_all_topics := []string{}
	var topic_map map[string]sarama.TopicDetail
	err := retry.Do(context.Background(), "列出 topics", func() error {
		var callErr error
		topic_map, callErr = ts.AD.ListTopics()
		return callErr
	})
	if err != nil {
		return err
	}

	topic_names := make([]string, 0, len(topic_map))
	for name := range topic_map {
		topic_names = append(topic_names, name)
	}
	sort.Strings(topic_names)
	for _, topic_ := range topic_names {
		detail := topic_map[topic_]

		t := &topic.Topic{}
		t.TopicName = topic_
		if val, ok := detail.ConfigEntries["retention.ms"]; ok {
			t.RetentionMs = val
		}
		t.NumPartitions = detail.NumPartitions
		t.ReplicationFactor = detail.ReplicationFactor
		logger.Debug("topic:", topic_)

		t_pm := map[int32]*topic.PartitionMetadata{}
		var meta []*sarama.TopicMetadata
		err := retry.Do(context.Background(), "查询 topic 分区元数据", func() error {
			var callErr error
			meta, callErr = ts.AD.DescribeTopics([]string{topic_})
			return callErr
		})
		if err != nil {
			return err
		}
		if len(meta) == 0 {
			return fmt.Errorf("topic %q has no metadata", topic_)
		}
		if meta[0].Err != sarama.ErrNoError {
			return fmt.Errorf("describe topic %q: %v", topic_, meta[0].Err)
		}

		for _, part_meta := range meta[0].Partitions {
			pm := &topic.PartitionMetadata{}
			pm.ID = part_meta.ID
			pm.Leader = part_meta.Leader
			pm.Replicas = part_meta.Replicas
			pm.OfflineReplicas = part_meta.OfflineReplicas
			pm.Isr = part_meta.Isr
			t_pm[part_meta.ID] = pm
		}
		t.PMs = t_pm
		all_topics[topic_] = t
	}
	ts.AllTP = all_topics
	//logrus.Info("nihao:", ts.ATP["nihao"].PMs[0].Isr)
	return err
}

// GetPrint 按 topic 名称和 partition ID 排序输出查询结果。
func (ts *Topics) GetPrint() error {

	f := prettyjson.NewFormatter()
	f.Indent = 0
	f.Newline = ""

	// 为了print好看
	exist_short_topics := make(map[string]*topic.ShortTopic)
	exist_topics := []string{}
	//logrus.Info("ExistTP:", ts.ExistTP)
	for topic_, attr := range ts.ExistTP {
		//logrus.Info(attr)
		short_t := &topic.ShortTopic{}
		short_t.TopicName = attr.TopicName
		short_t.NumPartitions = attr.NumPartitions
		short_t.ReplicationFactor = attr.ReplicationFactor
		short_t.RetentionMs = attr.RetentionMs
		exist_short_topics[topic_] = short_t
		exist_topics = append(exist_topics, topic_)
	}

	sort.Strings(exist_topics)
	for _, t := range exist_topics {
		s, _ := f.Marshal(exist_short_topics[t])
		fmt.Println(string(s))

		if ts.IsDetail {
			partition_ids := make([]int32, 0, len(ts.ExistTP[t].PMs))
			for id := range ts.ExistTP[t].PMs {
				partition_ids = append(partition_ids, id)
			}
			sort.Slice(partition_ids, func(i, j int) bool { return partition_ids[i] < partition_ids[j] })
			for _, id := range partition_ids {
				v := ts.ExistTP[t].PMs[id]
				s, _ := f.Marshal(v)
				fmt.Println(string(s))
			}
		}
	}

	return nil
}

// AnalyzeInputTopics 查询 topics 并按星号通配符筛选结果。
func (ts *Topics) AnalyzeInputTopics() error {

	var err error
	if err = ts.GetAllTopics(); err != nil {
		return err
	}
	ts.ExistTP, err = FuzzySearch(ts.InputTopicStr, ts.AllTP)
	if err != nil {
		return err
	}
	logger.Info("noExistTopics:", ts.NotExistTP)
	if err = ts.GetPrint(); err != nil {
		return err
	}

	return nil
}

// FuzzySearch 使用共享匹配器按精确名称或星号通配符筛选 topic。
func FuzzySearch(in_topics_str string, all_topics map[string]*topic.Topic) (map[string]*topic.Topic, error) {
	candidates := make([]string, 0, len(all_topics))
	for name := range all_topics {
		candidates = append(candidates, name)
	}
	names, err := matching.Names(in_topics_str, candidates)
	if err != nil {
		return nil, err
	}
	exist_topic := make(map[string]*topic.Topic, len(names))
	for _, name := range names {
		exist_topic[name] = all_topics[name]
	}
	return exist_topic, nil
}

// QueryTopicsRun 创建 Kafka 管理客户端并查询指定的 topic。
func QueryTopicsRun(newAdmin ports.AdminFactory, kafka_servers string, query_topics string, isDetail bool) (Topics, error) {

	var err error
	ts := Topics{}
	if err = matching.Validate(query_topics); err != nil {
		return ts, err
	}
	servers := strings.Split(kafka_servers, ",")
	ts.IsDetail = isDetail
	ts.InputTopicStr = query_topics
	ts.AD, err = newAdmin(servers)
	if err != nil {
		return ts, err
	}
	defer ts.AD.Close()

	if err = ts.AnalyzeInputTopics(); err != nil {
		return ts, err
	}

	return ts, nil

}
