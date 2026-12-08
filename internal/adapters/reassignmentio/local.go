// Package reassignmentio 将计划文件和 Kafka 脚本适配器组合为应用端口实现。
package reassignmentio

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// LocalAdapter 使用本地文件系统和 Kafka reassignment 脚本实现应用端口。
type LocalAdapter struct{}

// RunReassignmentScript 通过参数数组运行 Kafka reassignment 脚本。
func (LocalAdapter) RunReassignmentScript(ctx context.Context, configuredPath string, args ...string) (string, error) {
	command := exec.CommandContext(ctx, resolveScriptPath(configuredPath), args...)
	var stdout, stderr bytes.Buffer
	command.Stdout = &stdout
	command.Stderr = &stderr
	err := command.Run()
	output := strings.TrimSpace(stdout.String() + "\n" + stderr.String())
	if err != nil {
		return output, fmt.Errorf("Kafka reassignment 脚本执行失败: %w", err)
	}
	return output, nil
}

// ReassignmentPlanPath 返回 reassignment 计划文件的兼容路径。
func (LocalAdapter) ReassignmentPlanPath(configuredDirectory, topicName string, isTargetPlan bool) (string, error) {
	if topicName == "" || topicName == "." || topicName == ".." || strings.ContainsAny(topicName, `/\\`) {
		return "", fmt.Errorf("topic 名称 %q 不能用于 reassignment 文件名", topicName)
	}
	directory := configuredDirectory
	if directory == "" {
		directory = os.Getenv("KAFKA_REASSIGN_PLAN_DIR")
	}
	if directory == "" {
		directory = "."
	}
	fileName := "topic_" + topicName + ".json"
	if isTargetPlan {
		fileName = "topic_new_" + topicName + ".json"
	}
	return filepath.Join(directory, fileName), nil
}

// WriteReassignmentPlan 创建目录并覆盖写入 reassignment 计划文件。
func (LocalAdapter) WriteReassignmentPlan(path string, content []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return fmt.Errorf("创建计划目录: %w", err)
	}
	if err := os.WriteFile(path, content, 0644); err != nil {
		return fmt.Errorf("写入计划文件 %q: %w", path, err)
	}
	return nil
}

// resolveScriptPath 返回配置、环境变量或默认的 Kafka reassignment 脚本路径。
func resolveScriptPath(configuredPath string) string {
	// 按显式配置、环境变量、默认路径的顺序选择脚本。
	if configuredPath != "" {
		return configuredPath
	}
	if path := os.Getenv("KAFKA_REASSIGN_SCRIPT"); path != "" {
		return path
	}
	return "./kafka-reassign-partitions.sh"
}
