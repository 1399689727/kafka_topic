// 本文件将 Sarama Kafka 管理客户端适配为应用层 topic 管理端口。
package kafkaclient

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/domain/topic"

	"github.com/Shopify/sarama"
)

// topicAdminAdapter 使用 Sarama 实现应用层 topic 管理端口。
type topicAdminAdapter struct {
	admin sarama.ClusterAdmin
}

// NewTopicAdmin 创建并返回 topic 用例使用的管理端口。
func NewTopicAdmin(ctx context.Context, servers []string) (ports.TopicAdmin, error) {
	admin, err := NewAdmin(ctx, servers)
	if err != nil {
		return nil, err
	}
	return &topicAdminAdapter{admin: admin}, nil
}

// ListTopics 查询 topic 概要和 partition 元数据并转换为领域模型。
func (a *topicAdminAdapter) ListTopics() (map[string]*topic.Topic, error) {
	details, err := a.admin.ListTopics()
	if err != nil {
		return nil, err
	}
	topicNames := make([]string, 0, len(details))
	for name := range details {
		topicNames = append(topicNames, name)
	}
	sort.Strings(topicNames)

	result := make(map[string]*topic.Topic, len(details))
	for _, name := range topicNames {
		detail := details[name]
		metadata, err := a.admin.DescribeTopics([]string{name})
		if err != nil {
			return nil, fmt.Errorf("查询 topic %q 的 partition 元数据: %w", name, err)
		}
		if len(metadata) == 0 {
			return nil, fmt.Errorf("topic %q has no metadata", name)
		}
		if metadata[0].Err != sarama.ErrNoError {
			return nil, fmt.Errorf("describe topic %q: %v", name, metadata[0].Err)
		}

		var retentionMs *string
		if value, ok := detail.ConfigEntries["retention.ms"]; ok {
			retentionMs = value
		}
		item := &topic.Topic{
			ShortTopic: topic.ShortTopic{
				TopicName:         name,
				NumPartitions:     detail.NumPartitions,
				ReplicationFactor: detail.ReplicationFactor,
				RetentionMs:       retentionMs,
			},
			PMs: make(map[int32]*topic.PartitionMetadata, len(metadata[0].Partitions)),
		}
		for _, partition := range metadata[0].Partitions {
			item.PMs[partition.ID] = &topic.PartitionMetadata{
				ID:              partition.ID,
				Leader:          partition.Leader,
				Replicas:        partition.Replicas,
				OfflineReplicas: partition.OfflineReplicas,
				Isr:             partition.Isr,
			}
		}
		result[name] = item
	}
	return result, nil
}

// DeleteTopic 删除指定 topic。
func (a *topicAdminAdapter) DeleteTopic(name string) error {
	err := a.admin.DeleteTopic(name)
	if errors.Is(err, sarama.ErrUnknownTopicOrPartition) {
		// 会返回一个 error 对象，里面带着原始错误和格式化后的错误文本。
		//- %w：包装一个 error，这里包装的是 ports.ErrTopicNotFound，这样之后可以用 errors.Is 找到它。
		//- %s：把普通字符串 name 放进错误文本里。
		return fmt.Errorf("%w: %s", ports.ErrTopicNotFound, name)
	}
	return err
}

// CreateTopic 创建指定配置的 topic。
func (a *topicAdminAdapter) CreateTopic(name string, partitions int32, replicationFactor int16) error {
	err := a.admin.CreateTopic(name, &sarama.TopicDetail{
		NumPartitions:     partitions,
		ReplicationFactor: replicationFactor,
	}, false)
	if errors.Is(err, sarama.ErrTopicAlreadyExists) {
		return fmt.Errorf("%w: %s", ports.ErrTopicAlreadyExists, name)
	}
	return err
}

// CreatePartitions 增加 topic 的 partition 数量。
func (a *topicAdminAdapter) CreatePartitions(name string, partitions int32) error {
	return a.admin.CreatePartitions(name, partitions, nil, false)
}

// AlterTopicConfig 设置 topic 的单个配置项。
func (a *topicAdminAdapter) AlterTopicConfig(name, key, value string) error {
	return a.admin.AlterConfig(sarama.TopicResource, name, map[string]*string{key: &value}, false)
}

// Close 关闭底层 Sarama 管理客户端。
func (a *topicAdminAdapter) Close() error {
	return a.admin.Close()
}
