// Package ports 定义应用用例需要的外部依赖入口。
package ports

import (
	"context"

	"github.com/Shopify/sarama"
)

// AdminFactory 由命令入口注入 Kafka 管理客户端的创建实现。
// Port 定义应用层需要的接口，Adapter 提供这些接口的具体实现。
type AdminFactory func(ctx context.Context, servers []string) (sarama.ClusterAdmin, error)

// TopicReassignmentIO 描述 reassignment 用例需要的脚本与计划文件操作。
type TopicReassignmentIO interface {
	// RunReassignmentScript 运行指定的 Kafka 脚本参数，返回合并后的输出或执行错误。
	RunReassignmentScript(ctx context.Context, configuredPath string, args ...string) (string, error)
	// ReassignmentPlanPath 返回 topic 当前计划或目标计划的兼容文件路径。
	ReassignmentPlanPath(configuredDirectory, topicName string, isTargetPlan bool) (string, error)
	// WriteReassignmentPlan 创建所需目录并写入计划内容；失败时返回错误。
	WriteReassignmentPlan(path string, content []byte) error
}
