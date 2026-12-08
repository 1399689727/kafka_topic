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
func (ts *Topics) GetAllTopics(ctx context.Context) error {

	allTopics := map[string]*topic.Topic{}
	//_all_topics := []string{}
	var topicMap map[string]sarama.TopicDetail
	err := retry.Do(ctx, "列出 topics", func() error {
		var callErr error
		topicMap, callErr = ts.AD.ListTopics()
		return callErr
	})
	if err != nil {
		return err
	}

	topicNames := make([]string, 0, len(topicMap))
	for name := range topicMap {
		topicNames = append(topicNames, name)
	}
	sort.Strings(topicNames)
	for _, topicName := range topicNames {
		detail := topicMap[topicName]

		t := &topic.Topic{}
		t.TopicName = topicName
		if val, ok := detail.ConfigEntries["retention.ms"]; ok {
			t.RetentionMs = val
		}
		t.NumPartitions = detail.NumPartitions
		t.ReplicationFactor = detail.ReplicationFactor
		logger.Debug("topic:", topicName)

		tPm := map[int32]*topic.PartitionMetadata{}
		var meta []*sarama.TopicMetadata
		err := retry.Do(ctx, "查询 topic 分区元数据", func() error {
			var callErr error
			meta, callErr = ts.AD.DescribeTopics([]string{topicName})
			return callErr
		})
		if err != nil {
			return err
		}
		if len(meta) == 0 {
			return fmt.Errorf("topic %q has no metadata", topicName)
		}
		if meta[0].Err != sarama.ErrNoError {
			return fmt.Errorf("describe topic %q: %v", topicName, meta[0].Err)
		}

		for _, partMeta := range meta[0].Partitions {
			pm := &topic.PartitionMetadata{}
			pm.ID = partMeta.ID
			pm.Leader = partMeta.Leader
			pm.Replicas = partMeta.Replicas
			pm.OfflineReplicas = partMeta.OfflineReplicas
			pm.Isr = partMeta.Isr
			tPm[partMeta.ID] = pm
		}
		t.PMs = tPm
		allTopics[topicName] = t
	}
	ts.AllTP = allTopics
	//logrus.Info("nihao:", ts.ATP["nihao"].PMs[0].Isr)
	return err
}

// GetPrint 按 topic 名称和 partition ID 排序输出查询结果。
func (ts *Topics) GetPrint() error {

	f := prettyjson.NewFormatter()
	f.Indent = 0
	f.Newline = ""

	// 为了print好看
	existShortTopics := make(map[string]*topic.ShortTopic)
	existTopics := []string{}
	//logrus.Info("ExistTP:", ts.ExistTP)
	for topicName, attr := range ts.ExistTP {
		//logrus.Info(attr)
		shortT := &topic.ShortTopic{}
		shortT.TopicName = attr.TopicName
		shortT.NumPartitions = attr.NumPartitions
		shortT.ReplicationFactor = attr.ReplicationFactor
		shortT.RetentionMs = attr.RetentionMs
		existShortTopics[topicName] = shortT
		existTopics = append(existTopics, topicName)
	}

	sort.Strings(existTopics)
	for _, t := range existTopics {
		s, _ := f.Marshal(existShortTopics[t])
		fmt.Println(string(s))

		if ts.IsDetail {
			partitionIDs := make([]int32, 0, len(ts.ExistTP[t].PMs))
			for id := range ts.ExistTP[t].PMs {
				partitionIDs = append(partitionIDs, id)
			}
			sort.Slice(partitionIDs, func(i, j int) bool { return partitionIDs[i] < partitionIDs[j] })
			for _, id := range partitionIDs {
				v := ts.ExistTP[t].PMs[id]
				s, _ := f.Marshal(v)
				fmt.Println(string(s))
			}
		}
	}

	return nil
}

// analyzeInputTopics 查询 topics 并按星号通配符筛选结果。
func (ts *Topics) analyzeInputTopics(ctx context.Context) error {

	var err error
	if err = ts.GetAllTopics(ctx); err != nil {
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
func FuzzySearch(inTopicsStr string, allTopics map[string]*topic.Topic) (map[string]*topic.Topic, error) {
	candidates := make([]string, 0, len(allTopics))
	for name := range allTopics {
		candidates = append(candidates, name)
	}
	names, err := matching.Names(inTopicsStr, candidates)
	if err != nil {
		return nil, err
	}
	existTopic := make(map[string]*topic.Topic, len(names))
	for _, name := range names {
		existTopic[name] = allTopics[name]
	}
	return existTopic, nil
}

// QueryTopicsRun 创建 Kafka 管理客户端并查询指定的 topic。
func QueryTopicsRun(ctx context.Context, newAdmin ports.AdminFactory, kafkaServers string, queryTopics string, isDetail bool) (Topics, error) {

	var err error
	ts := Topics{}
	if err = matching.Validate(queryTopics); err != nil {
		return ts, err
	}
	servers := strings.Split(kafkaServers, ",")
	ts.IsDetail = isDetail
	ts.InputTopicStr = queryTopics
	ts.AD, err = newAdmin(ctx, servers)
	if err != nil {
		return ts, err
	}
	defer ts.AD.Close()

	if err = ts.analyzeInputTopics(ctx); err != nil {
		return ts, err
	}

	return ts, nil

}
