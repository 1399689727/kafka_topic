// Package topic 定义 Kafka topic、partition 和 broker 的领域数据结构。
package topic

// PartitionMetadata 保存单个 partition 的 leader、副本和 ISR 元数据。
type PartitionMetadata struct {
	ID              int32
	Leader          int32
	Replicas        []int32
	OfflineReplicas []int32
	NewReplicas     []int32
	Isr             []int32
}

// ShortTopic 保存 topic 的概要属性。
type ShortTopic struct {
	TopicName         string
	NumPartitions     int32
	ReplicationFactor int16
	RetentionMs       *string
}

// Topic 组合 topic 概要、partition 元数据和迁移状态。
type Topic struct {
	ShortTopic
	PMs    map[int32]*PartitionMetadata
	IsMove bool
}

// Broker 保存 Kafka broker 的 ID、rack 和地址。
type Broker struct {
	BrokerID int32
	Rack     string
	Addr     string
}
