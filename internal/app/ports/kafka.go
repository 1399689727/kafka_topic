// Package ports 定义应用用例需要的外部依赖入口。
package ports

import (
	"context"
	"errors"

	"kafka_topic/internal/domain/topic"
)

var (
	// ErrTopicNotFound 表示 Kafka 中不存在目标 topic。
	ErrTopicNotFound = errors.New("topic 不存在")
	// ErrTopicAlreadyExists 表示 Kafka 中已存在同名 topic。
	ErrTopicAlreadyExists = errors.New("topic 已存在")
)

// BrokerAdmin 描述 broker 查询用例需要的最小 Kafka 管理能力。
type BrokerAdmin interface {
	// DescribeBrokers 查询集群 broker 元数据并转换为领域模型。
	DescribeBrokers() ([]topic.Broker, error)
	// Close 释放 Kafka 管理客户端资源。
	Close() error
}

// BrokerAdminFactory 创建 broker 查询和 reassignment 用例使用的管理端口。
type BrokerAdminFactory func(ctx context.Context, servers []string) (BrokerAdmin, error)

// BrokerOutput 描述 broker 查询结果的输出能力。
type BrokerOutput interface {
	// PrintBrokers 按 broker ID 顺序展示 broker 元数据。
	PrintBrokers(brokers []topic.Broker) error
}

// ReassignmentSummaryOutput 描述 reassignment 计划摘要的输出能力。
type ReassignmentSummaryOutput interface {
	// PrintReassignmentSummary 展示目标 broker 和受影响 topic 名称。
	PrintReassignmentSummary(availableBrokerIDs string, affectedTopicNames []string) error
}

// TopicAdmin 描述 topic 用例需要的 Kafka 操作，不暴露 Sarama 类型。
type TopicAdmin interface {
	// ListTopics 查询 topic 概要和 partition 元数据。
	ListTopics() (map[string]*topic.Topic, error)
	// DeleteTopic 删除指定 topic。
	DeleteTopic(name string) error
	// CreateTopic 按指定 partition 数和副本因子创建 topic。
	CreateTopic(name string, partitions int32, replicationFactor int16) error
	// CreatePartitions 增加 topic 的 partition 数量。
	CreatePartitions(name string, partitions int32) error
	// AlterTopicConfig 设置 topic 的单个配置项。
	AlterTopicConfig(name, key, value string) error
	// Close 释放 Kafka 管理客户端资源。
	Close() error
}

// TopicAdminFactory 由命令入口注入 topic 用例所需的 Kafka 管理端口实现。
type TopicAdminFactory func(ctx context.Context, servers []string) (TopicAdmin, error)

// TopicOutput 描述应用用例需要的 topic 结果输出能力。
type TopicOutput interface {
	// PrintTopics 按 topic 名称输出概要；detail 为 true 时同时输出 partition 详情。
	PrintTopics(topics map[string]*topic.Topic, detail bool) error
}

// ConsumerGroupInfo 保存 consumer group 的概要及可选成员详情。
type ConsumerGroupInfo struct {
	GroupID string                // Consumer group 的标识。
	State   string                // Consumer group 当前状态。
	Members []ConsumerGroupMember // Consumer group 的成员详情。
}

// ConsumerGroupMember 保存 consumer group 成员的展示字段。
type ConsumerGroupMember struct {
	MemberID   string // Consumer group 成员的标识。
	ClientID   string // 成员连接使用的客户端标识。
	ClientHost string // 成员连接的主机地址。
}

// ConsumerGroupAdmin 描述 consumer group 用例需要的只读 Kafka 操作。
type ConsumerGroupAdmin interface {
	// ListConsumerGroups 返回集群中的 group ID 和协议类型。
	ListConsumerGroups() (map[string]string, error)
	// DescribeConsumerGroups 查询指定 groups 的状态和成员。
	DescribeConsumerGroups(groupIDs []string) ([]ConsumerGroupInfo, error)
	// Close 释放 Kafka 管理客户端资源。
	Close() error
}

// ConsumerGroupAdminFactory 创建 consumer group 用例使用的 Kafka 管理端口。
type ConsumerGroupAdminFactory func(ctx context.Context, servers []string) (ConsumerGroupAdmin, error)

// ConsumerGroupOutput 描述 consumer group 查询结果的输出能力。
type ConsumerGroupOutput interface {
	// PrintConsumerGroups 按 group 和 member ID 顺序输出查询结果。
	PrintConsumerGroups(groups []ConsumerGroupInfo, detail bool) error
}

// TopicReassignmentIO 描述 reassignment 用例需要的脚本与计划文件操作。
type TopicReassignmentIO interface {
	// RunReassignmentScript 运行指定的 Kafka 脚本参数，返回合并后的输出或执行错误。
	RunReassignmentScript(ctx context.Context, configuredPath string, args ...string) (string, error)
	// ReassignmentPlanPath 返回 topic 当前计划或目标计划的兼容文件路径。
	ReassignmentPlanPath(configuredDirectory, topicName string, isTargetPlan bool) (string, error)
	// WriteReassignmentPlan 创建所需目录并写入计划内容；失败时返回错误。
	WriteReassignmentPlan(path string, content []byte) error
}
