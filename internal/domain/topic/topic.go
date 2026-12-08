// Package topic 定义 Kafka topic、partition 和 broker 的领域数据结构。
package topic

// PartitionMetadata 保存单个 partition 的 leader、副本和 ISR 元数据。
type PartitionMetadata struct {
	ID              int32   // partition 在 topic 中的编号。
	Leader          int32   // 当前负责该 partition 的 broker ID。
	Replicas        []int32 // 当前副本所在的 broker ID 列表。
	OfflineReplicas []int32 // 当前不可用的副本 broker ID 列表。
	NewReplicas     []int32 // reassignment 期间配置的新副本 broker ID 列表。
	Isr             []int32 // 当前保持同步的副本 broker ID 列表。
}

// ShortTopic 保存 topic 的概要属性。
type ShortTopic struct {
	TopicName         string  // topic 名称。
	NumPartitions     int32   // topic 的 partition 数量。
	ReplicationFactor int16   // topic 的副本因子。
	RetentionMs       *string // retention.ms 配置；nil 表示未读取到该配置。
}

// Topic 组合 topic 概要、partition 元数据和迁移状态。
type Topic struct {
	ShortTopic                              // topic 名称、分区数和副本因子等概要信息。
	PMs        map[int32]*PartitionMetadata // 按 partition ID 索引的元数据。
	IsMove     bool                         // topic 是否处于迁移处理状态。
}

// Broker 保存 Kafka broker 的 ID、rack 和地址。
type Broker struct {
	BrokerID int32  // Kafka broker 的 ID。
	Rack     string // broker 所属的机架标识。
	Addr     string // broker 的连接地址。
}
