// Package reassignscript 负责启动 Kafka reassignment 外部脚本并收集输出。
package reassignscript

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

// Path 返回显式配置、环境配置或默认的脚本路径。
func Path(configured string) string {
	if configured != "" {
		return configured
	}
	if path := os.Getenv("KAFKA_REASSIGN_SCRIPT"); path != "" {
		return path
	}
	return "./kafka-reassign-partitions.sh"
}

// Run 使用参数数组启动脚本，并返回标准输出与错误输出。
func Run(ctx context.Context, configuredPath string, args ...string) (string, error) {
	command := exec.CommandContext(ctx, Path(configuredPath), args...)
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
