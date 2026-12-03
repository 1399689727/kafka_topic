// Package planstore 负责 reassignment 计划路径解析和 JSON 文件写入。
package planstore

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Path 构造兼容命名的计划文件路径并阻止 topic 名称逃逸目录。
func Path(configuredDir, topic string, target bool) (string, error) {
	if topic == "" || topic == "." || topic == ".." || strings.ContainsAny(topic, `/\\`) {
		return "", fmt.Errorf("topic 名称 %q 不能用于 reassignment 文件名", topic)
	}
	dir := configuredDir
	if dir == "" {
		dir = os.Getenv("KAFKA_REASSIGN_PLAN_DIR")
	}
	if dir == "" {
		dir = "."
	}
	name := "topic_" + topic + ".json"
	if target {
		name = "topic_new_" + topic + ".json"
	}
	return filepath.Join(dir, name), nil
}

// Write 创建计划目录并以覆盖方式写入 reassignment JSON 数据。
func Write(path string, content []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return fmt.Errorf("创建计划目录: %w", err)
	}
	if err := os.WriteFile(path, content, 0644); err != nil {
		return fmt.Errorf("写入计划文件 %q: %w", path, err)
	}
	return nil
}
