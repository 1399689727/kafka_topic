// Package reassignmentio 将计划文件和 Kafka 脚本适配器组合为应用端口实现。
package reassignmentio

import (
	"context"

	"kafka_topic/internal/adapters/planstore"
	"kafka_topic/internal/adapters/reassignscript"
)

// Local 使用本地文件系统和 Kafka reassignment 脚本实现应用端口。
type Local struct{}

// RunScript 通过参数数组运行配置的 Kafka reassignment 脚本。
func (Local) RunScript(ctx context.Context, configuredPath string, args ...string) (string, error) {
	return reassignscript.Run(ctx, configuredPath, args...)
}

// PlanPath 返回 reassignment 计划文件的兼容路径。
func (Local) PlanPath(configuredDir, topic string, target bool) (string, error) {
	return planstore.Path(configuredDir, topic, target)
}

// WritePlan 创建目录并覆盖写入 reassignment 计划文件。
func (Local) WritePlan(path string, content []byte) error {
	return planstore.Write(path, content)
}
