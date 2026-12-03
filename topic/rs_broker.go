// Package topic 定义 topic/broker 数据及 Kafka partition reassignment 计划。
package topic

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"kafka_topic/logger"
	"kafka_topic/retry"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// ReassignmentTimeout 限制一次 Kafka partition reassignment 的最长等待时间。
const ReassignmentTimeout = 10 * time.Minute

// OpTopicInterface 描述单个 topic 的 reassignment 计划与执行步骤。
type OpTopicInterface interface {
	getIsRun() bool
	old_plan() error
	new_plan() error
	write() error
	exec() error
}

// plan 依次读取旧计划、生成目标计划并写入文件。
func plan(op OpTopicInterface) error {
	if err := op.old_plan(); err != nil {
		return err
	}
	if err := op.new_plan(); err != nil {
		return err
	}
	return op.write()
}

// OpRun 生成计划，并仅在 run 开关启用时执行 reassignment。
func OpRun(op OpTopicInterface) error {
	if err := plan(op); err != nil {
		return err
	}
	if !op.getIsRun() {
		return nil
	}
	return op.exec()
}

// OperateTopic 保存单个 topic 的迁移参数和计划状态。
type OperateTopic struct {
	Topic
	newFname    string
	oldPP       PartitionPlan
	newPP       PartitionPlan
	LeftBrokers string
	ZkAddr      string
	IsRun       bool
	Brokers     map[int32]*Broker
	Context     context.Context
	ScriptPath  string
	PlanDir     string
}

// PartitionAttr 对应 Kafka reassignment JSON 中一个 partition 的目标分配。
type PartitionAttr struct {
	Topic     string   `json:"topic"`
	Partition int      `json:"partition"`
	Replica   []int32  `json:"replicas"`
	LogDirs   []string `json:"log_dirs"`
}

// PartitionPlan 对应 Kafka reassignment JSON 文件。
type PartitionPlan struct {
	Version    int             `json:"version"`
	Partitions []PartitionAttr `json:"partitions"`
}

// getIsRun 返回当前操作是否允许执行实际的 reassignment。
func (op *OperateTopic) getIsRun() bool { return op.IsRun }

// getTopicName 返回当前操作关联的 topic 名称。
func (op *OperateTopic) getTopicName() string { return op.Topic.TopicName }

// exec 调用 Kafka reassignment 脚本并在十分钟内轮询执行结果。
func (op *OperateTopic) exec() error {
	ctx, cancel := context.WithTimeout(op.context(), ReassignmentTimeout)
	defer cancel()
	args := []string{
		"--zookeeper", op.ZkAddr,
		"--reassignment-json-file", op.newFname,
		"--execute",
	}
	output, err := op.runScript(ctx, args...)
	if err == nil && strings.Contains(strings.ToLower(output), "existing assignment running") {
		return fmt.Errorf("已有 reassignment 正在运行；本次操作未启动: %s", output)
	}
	if err != nil {
		if strings.Contains(strings.ToLower(output), "existing assignment running") {
			return fmt.Errorf("已有 reassignment 正在运行；本次操作未启动: %s", strings.TrimSpace(output))
		}
		firstErr := err
		if waitErr := waitRetry(ctx); waitErr != nil {
			return fmt.Errorf("执行 reassignment 失败，无法等待安全重试: %v; %w", firstErr, waitErr)
		}
		state, verifyErr := op.verify(ctx)
		if verifyErr != nil {
			return fmt.Errorf("执行 reassignment 失败: %v; 检查当前状态失败: %w", firstErr, verifyErr)
		}
		if state.inProgress || state.completed {
			logger.Info("reassignment 已启动或已完成；不重复提交 execute 命令")
		} else {
			output, err = op.runScript(ctx, args...)
			if err != nil {
				return fmt.Errorf("reassignment 首次失败: %v; 重试失败: %w; 输出: %s", firstErr, err, strings.TrimSpace(output))
			}
		}
	}

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		state, err := op.verify(ctx)
		if err != nil {
			return err
		}
		if state.completed && !state.inProgress {
			logger.Info("reassignment 完成:", op.newFname)
			return nil
		}
		if !state.inProgress && !state.completed {
			return fmt.Errorf("无法从 Kafka 脚本输出确认 reassignment 状态: %s", strings.TrimSpace(state.output))
		}
		logger.Info("reassignment 仍在执行:", op.TopicName)
		select {
		case <-ctx.Done():
			return fmt.Errorf("topic %q reassignment 超过 %s 或被取消: %w", op.TopicName, ReassignmentTimeout, ctx.Err())
		case <-ticker.C:
		}
	}
}

// verify 执行一次无副作用的 Kafka reassignment 状态查询。
func (op *OperateTopic) verify(ctx context.Context) (verifyState, error) {
	args := []string{
		"--zookeeper", op.ZkAddr,
		"--reassignment-json-file", op.newFname,
		"--verify",
	}
	var output string
	err := retry.Do(ctx, "查询 reassignment 状态", func() error {
		var callErr error
		output, callErr = op.runScript(ctx, args...)
		return callErr
	})
	if err != nil {
		return verifyState{}, fmt.Errorf("验证 topic %q reassignment 状态: %w; 输出: %s", op.TopicName, err, output)
	}
	state, err := parseVerifyOutput(output)
	if err != nil {
		return state, fmt.Errorf("验证输出无法识别 topic %q 的状态: %w; 输出: %s", op.TopicName, err, output)
	}
	return state, nil
}

// verifyState 保存 Kafka verify 输出中解析出的 reassignment 状态。
type verifyState struct {
	inProgress bool
	completed  bool
	output     string
}

// old_plan 写入 topic 选择文件、调用脚本生成旧 reassignment 计划并解析 JSON。
func (op *OperateTopic) old_plan() error {
	if err := validatePlanTopic(op.TopicName); err != nil {
		return err
	}
	planPath, err := op.planPath(false)
	if err != nil {
		return err
	}
	selection := struct {
		Topics []struct {
			Topic string `json:"topic"`
		} `json:"topics"`
		Version int `json:"version"`
	}{Version: 1}
	selection.Topics = []struct {
		Topic string `json:"topic"`
	}{{Topic: op.TopicName}}
	selectionJSON, err := json.MarshalIndent(selection, "", "  ")
	if err != nil {
		return fmt.Errorf("编码 topic 选择文件: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(planPath), 0755); err != nil {
		return fmt.Errorf("创建计划目录: %w", err)
	}
	if err := os.WriteFile(planPath, selectionJSON, 0644); err != nil {
		return fmt.Errorf("写入计划文件 %q: %w", planPath, err)
	}
	logger.Info("生成 reassignment 计划:", op.TopicName)
	args := []string{
		"--zookeeper", op.ZkAddr,
		"--topics-to-move-json-file", planPath,
		"--broker-list", op.LeftBrokers,
		"--generate",
	}
	ctx, cancel := context.WithTimeout(op.context(), 2*time.Minute)
	defer cancel()
	var output string
	err = retry.Do(ctx, "生成 reassignment 计划", func() error {
		var callErr error
		output, callErr = op.runScript(ctx, args...)
		return callErr
	})
	if err != nil {
		return fmt.Errorf("生成 topic %q 的 reassignment 计划失败: %w; 输出: %s", op.TopicName, err, strings.TrimSpace(output))
	}
	if !strings.Contains(strings.ToLower(output), "proposed partition reassignment configuration") {
		return fmt.Errorf("Kafka 脚本未返回 proposed reassignment 配置: %s", strings.TrimSpace(output))
	}
	start := strings.Index(output, "{")
	end := strings.LastIndex(output, "}")
	if start < 0 || end < start {
		return fmt.Errorf("Kafka 脚本输出中没有完整 JSON 计划: %s", strings.TrimSpace(output))
	}
	if err := json.Unmarshal([]byte(output[start:end+1]), &op.oldPP); err != nil {
		return fmt.Errorf("解析 topic %q 的 reassignment JSON: %w", op.TopicName, err)
	}
	if len(op.oldPP.Partitions) == 0 {
		return fmt.Errorf("topic %q 的 reassignment 计划为空", op.TopicName)
	}
	return nil
}

// new_plan 默认沿用 Kafka 脚本生成的 partition 分配计划。
func (op *OperateTopic) new_plan() error {
	op.newPP = op.oldPP
	return nil
}

// write 将目标 reassignment 计划写入兼容命名的 JSON 文件。
func (op *OperateTopic) write() error {
	content, err := json.MarshalIndent(op.newPP, "", "  ")
	if err != nil {
		return fmt.Errorf("编码 reassignment 计划: %w", err)
	}
	path, err := op.planPath(true)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return fmt.Errorf("创建计划目录: %w", err)
	}
	if err := os.WriteFile(path, content, 0644); err != nil {
		return fmt.Errorf("写入 reassignment 计划 %q: %w", path, err)
	}
	op.newFname = path
	logger.Info("计划文件已写入:", path)
	return nil
}

// runScript 使用参数数组运行 Kafka reassignment 脚本并返回完整输出。
func (op *OperateTopic) runScript(ctx context.Context, args ...string) (string, error) {
	command := exec.CommandContext(ctx, op.scriptPath(), args...)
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

// context 返回调用方上下文；未提供时使用后台上下文。
func (op *OperateTopic) context() context.Context {
	if op.Context != nil {
		return op.Context
	}
	return context.Background()
}

// scriptPath 返回配置的 Kafka reassignment 脚本路径。
func (op *OperateTopic) scriptPath() string {
	if op.ScriptPath != "" {
		return op.ScriptPath
	}
	if path := os.Getenv("KAFKA_REASSIGN_SCRIPT"); path != "" {
		return path
	}
	return "./kafka-reassign-partitions.sh"
}

// planPath 返回兼容命名的计划文件路径。
func (op *OperateTopic) planPath(target bool) (string, error) {
	if err := validatePlanTopic(op.TopicName); err != nil {
		return "", err
	}
	dir := op.PlanDir
	if dir == "" {
		dir = os.Getenv("KAFKA_REASSIGN_PLAN_DIR")
	}
	if dir == "" {
		dir = "."
	}
	name := "topic_" + op.TopicName + ".json"
	if target {
		name = "topic_new_" + op.TopicName + ".json"
	}
	return filepath.Join(dir, name), nil
}

// validatePlanTopic 阻止 topic 名称被用于逃逸计划目录的文件路径。
func validatePlanTopic(name string) error {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, `/\\`) {
		return fmt.Errorf("topic 名称 %q 不能用于 reassignment 文件名", name)
	}
	return nil
}

// waitRetry 在上下文允许时按仓库约定等待重试间隔。
func waitRetry(ctx context.Context) error {
	timer := time.NewTimer(retry.Delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// parseVerifyOutput 对脚本状态输出作可重复解析，供单元测试和状态判断使用。
func parseVerifyOutput(output string) (verifyState, error) {
	lower := strings.ToLower(output)
	state := verifyState{
		inProgress: strings.Contains(lower, "in progress"),
		completed:  strings.Contains(lower, "completed successfully"),
		output:     output,
	}
	if !state.inProgress && !state.completed {
		return state, errors.New("reassignment 状态输出不包含进行中或完成标记")
	}
	return state, nil
}
