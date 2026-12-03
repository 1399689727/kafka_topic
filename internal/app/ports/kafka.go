// Package ports 定义应用用例需要的外部依赖入口。
package ports

import (
	"context"

	"github.com/Shopify/sarama"
)

// AdminFactory 由命令入口注入 Kafka 管理客户端的创建实现。
type AdminFactory func(servers []string) (sarama.ClusterAdmin, error)

// ReassignmentIO 描述 reassignment 用例需要的脚本与计划文件操作。
type ReassignmentIO interface {
	RunScript(ctx context.Context, configuredPath string, args ...string) (string, error)
	PlanPath(configuredDir, topic string, target bool) (string, error)
	WritePlan(path string, content []byte) error
}
