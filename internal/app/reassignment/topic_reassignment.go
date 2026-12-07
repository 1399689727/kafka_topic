// Package reassignment 构造 partition 迁移计划并协调计划执行。
package reassignment

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/domain/topic"
	"kafka_topic/internal/platform/logger"
	"kafka_topic/internal/platform/retry"
)

// reassignmentTimeout 限制一次 Kafka partition reassignment 的最长等待时间。
const reassignmentTimeout = 10 * time.Minute

// topicReassignmentOperation 描述单个 topic 的 reassignment 计划与执行步骤。
type topicReassignmentOperation interface {
	shouldRun() bool
	loadCurrentPlan() error
	buildTargetPlan() error
	writeTargetPlan() error
	executeReassignment() error
}

// buildAndWriteReassignmentPlan 依次读取当前计划、生成目标计划并写入文件。
func buildAndWriteReassignmentPlan(op topicReassignmentOperation) error {
	if err := op.loadCurrentPlan(); err != nil {
		return err
	}
	if err := op.buildTargetPlan(); err != nil {
		return err
	}
	return op.writeTargetPlan()
}

// runTopicReassignment 生成计划，并仅在 run 开关启用时执行 reassignment。
func runTopicReassignment(op topicReassignmentOperation) error {
	if err := buildAndWriteReassignmentPlan(op); err != nil {
		return err
	}
	if !op.shouldRun() {
		return nil
	}
	return op.executeReassignment()
}

// topicReassignment 保存单个 topic 的迁移参数和计划状态。
type topicReassignment struct {
	topic.Topic
	targetPlanPath        string
	currentPlan           reassignmentPlan
	targetPlan            reassignmentPlan
	availableBrokerIDs    string
	zookeeperAddress      string
	runEnabled            bool
	brokers               map[int32]*topic.Broker
	operationContextValue context.Context
	scriptPath            string
	planDir               string
	reassignmentIO        ports.TopicReassignmentIO
}

// partitionAssignment 对应 Kafka reassignment JSON 中一个 partition 的目标分配。
type partitionAssignment struct {
	Topic     string   `json:"topic"`
	Partition int      `json:"partition"`
	Replica   []int32  `json:"replicas"`
	LogDirs   []string `json:"log_dirs"`
}

// reassignmentPlan 对应 Kafka reassignment JSON 文件。
type reassignmentPlan struct {
	Version    int                   `json:"version"`
	Partitions []partitionAssignment `json:"partitions"`
}

// shouldRun 返回当前操作是否允许执行实际的 reassignment。
func (op *topicReassignment) shouldRun() bool { return op.runEnabled }

// executeReassignment 调用 Kafka 脚本并轮询执行结果。
func (op *topicReassignment) executeReassignment() error {
	ctx, cancel := context.WithTimeout(op.operationContext(), reassignmentTimeout)
	defer cancel()
	// /usr/local/kafka_9092/bin/kafka-reassign-partitions.sh --zookeeper 10.9.10.18:2181 --reassignment-json-file ./topic_new_test0002.json --execute
	args := []string{
		"--zookeeper", op.zookeeperAddress,
		"--reassignment-json-file", op.targetPlanPath,
		"--execute",
	}
	output, err := op.runReassignmentScript(ctx, args...)
	if err == nil && strings.Contains(strings.ToLower(output), "existing assignment running") {
		return fmt.Errorf("已有 reassignment 正在运行；本次操作未启动: %s", output)
	}
	if err != nil {
		if strings.Contains(strings.ToLower(output), "existing assignment running") {
			return fmt.Errorf("已有 reassignment 正在运行；本次操作未启动: %s", strings.TrimSpace(output))
		}
		firstErr := err
		if waitErr := waitBeforeRetry(ctx); waitErr != nil {
			return fmt.Errorf("执行 reassignment 失败，无法等待安全重试: %v; %w", firstErr, waitErr)
		}
		state, verifyErr := op.verifyReassignment(ctx)
		if verifyErr != nil {
			return fmt.Errorf("执行 reassignment 失败: %v; 检查当前状态失败: %w", firstErr, verifyErr)
		}
		if state.inProgress || state.completed {
			logger.Info("reassignment 已启动或已完成；不重复提交 execute 命令")
		} else {
			output, err = op.runReassignmentScript(ctx, args...)
			if err != nil {
				return fmt.Errorf("reassignment 首次失败: %v; 重试失败: %w; 输出: %s", firstErr, err, strings.TrimSpace(output))
			}
		}
	}

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		state, err := op.verifyReassignment(ctx)
		if err != nil {
			return err
		}
		if state.completed && !state.inProgress {
			logger.Info("reassignment 完成:", op.targetPlanPath)
			return nil
		}
		if !state.inProgress && !state.completed {
			return fmt.Errorf("无法从 Kafka 脚本输出确认 reassignment 状态: %s", strings.TrimSpace(state.output))
		}
		logger.Info("reassignment 仍在执行:", op.Topic.TopicName)
		select {
		case <-ctx.Done():
			return fmt.Errorf("topic %q reassignment 超过 %s 或被取消: %w", op.Topic.TopicName, reassignmentTimeout, ctx.Err())
		case <-ticker.C:
		}
	}
}

// verifyReassignment 执行一次无副作用的 reassignment 状态查询。
func (op *topicReassignment) verifyReassignment(ctx context.Context) (reassignmentVerification, error) {
	// /usr/local/kafka_9092/bin/kafka-reassign-partitions.sh --zookeeper 10.9.10.18:2181 --reassignment-json-file ./topic_new_test0002.json --verify
	args := []string{
		"--zookeeper", op.zookeeperAddress,
		"--reassignment-json-file", op.targetPlanPath,
		"--verify",
	}
	var output string
	err := retry.Do(ctx, "查询 reassignment 状态", func() error {
		var callErr error
		output, callErr = op.runReassignmentScript(ctx, args...)
		return callErr
	})
	if err != nil {
		return reassignmentVerification{}, fmt.Errorf("验证 topic %q reassignment 状态: %w; 输出: %s", op.Topic.TopicName, err, output)
	}
	state, err := parseReassignmentVerification(output)
	if err != nil {
		return state, fmt.Errorf("验证输出无法识别 topic %q 的状态: %w; 输出: %s", op.Topic.TopicName, err, output)
	}
	return state, nil
}

// reassignmentVerification 保存 Kafka verify 输出中解析出的 reassignment 状态。
type reassignmentVerification struct {
	inProgress bool
	completed  bool
	output     string
}

// loadCurrentPlan 写入 topic 选择文件、调用脚本生成旧 reassignment 计划并解析 JSON。
func (op *topicReassignment) loadCurrentPlan() error {
	if op.reassignmentIO == nil {
		return errors.New("reassignment 文件和脚本适配器未配置")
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
	}{{Topic: op.Topic.TopicName}}
	selectionJSON, err := json.MarshalIndent(selection, "", "  ")
	if err != nil {
		return fmt.Errorf("编码 topic 选择文件: %w", err)
	}
	if err := op.reassignmentIO.WriteReassignmentPlan(planPath, selectionJSON); err != nil {
		return err
	}
	logger.Info("生成 reassignment 计划:", op.Topic.TopicName)
	// /usr/local/kafka_9092/bin/kafka-reassign-partitions.sh --zookeeper 10.9.10.18:2181 --topics-to-move-json-file ./topic_test0002.json --broker-list 1,2,3 --generate
	args := []string{
		"--zookeeper", op.zookeeperAddress,
		"--topics-to-move-json-file", planPath,
		"--broker-list", op.availableBrokerIDs,
		"--generate",
	}
	ctx, cancel := context.WithTimeout(op.operationContext(), 2*time.Minute)
	defer cancel()
	var output string
	err = retry.Do(ctx, "生成 reassignment 计划", func() error {
		var callErr error
		output, callErr = op.runReassignmentScript(ctx, args...)
		return callErr
	})
	if err != nil {
		return fmt.Errorf("生成 topic %q 的 reassignment 计划失败: %w; 输出: %s", op.Topic.TopicName, err, strings.TrimSpace(output))
	}
	if !strings.Contains(strings.ToLower(output), "proposed partition reassignment configuration") {
		return fmt.Errorf("Kafka 脚本未返回 proposed reassignment 配置: %s", strings.TrimSpace(output))
	}
	start := strings.Index(output, "{")
	end := strings.LastIndex(output, "}")
	if start < 0 || end < start {
		return fmt.Errorf("Kafka 脚本输出中没有完整 JSON 计划: %s", strings.TrimSpace(output))
	}
	if err := json.Unmarshal([]byte(output[start:end+1]), &op.currentPlan); err != nil {
		return fmt.Errorf("解析 topic %q 的 reassignment JSON: %w", op.Topic.TopicName, err)
	}
	if len(op.currentPlan.Partitions) == 0 {
		return fmt.Errorf("topic %q 的 reassignment 计划为空", op.Topic.TopicName)
	}
	return nil
}

// buildTargetPlan 默认沿用 Kafka 脚本生成的 partition 分配计划。
func (op *topicReassignment) buildTargetPlan() error {
	op.targetPlan = op.currentPlan
	return nil
}

// writeTargetPlan 将目标 reassignment 计划写入兼容命名的 JSON 文件。
func (op *topicReassignment) writeTargetPlan() error {
	content, err := json.MarshalIndent(op.targetPlan, "", "  ")
	if err != nil {
		return fmt.Errorf("编码 reassignment 计划: %w", err)
	}
	path, err := op.planPath(true)
	if err != nil {
		return err
	}
	if op.reassignmentIO == nil {
		return errors.New("reassignment 文件和脚本适配器未配置")
	}
	if err := op.reassignmentIO.WriteReassignmentPlan(path, content); err != nil {
		return fmt.Errorf("写入 reassignment 计划: %w", err)
	}
	op.targetPlanPath = path
	logger.Info("计划文件已写入:", path)
	return nil
}

// runReassignmentScript 使用参数数组运行脚本并返回完整输出。
func (op *topicReassignment) runReassignmentScript(ctx context.Context, args ...string) (string, error) {
	if op.reassignmentIO == nil {
		return "", errors.New("reassignment 文件和脚本适配器未配置")
	}
	return op.reassignmentIO.RunReassignmentScript(ctx, op.scriptPath, args...)
}

// operationContext 返回调用方上下文；未提供时使用后台上下文。
func (op *topicReassignment) operationContext() context.Context {
	if op.operationContextValue != nil {
		return op.operationContextValue
	}
	return context.Background()
}

// planPath 返回目标或当前 reassignment 计划文件路径。
func (op *topicReassignment) planPath(isTargetPlan bool) (string, error) {
	if op.reassignmentIO == nil {
		return "", errors.New("reassignment 文件和脚本适配器未配置")
	}
	return op.reassignmentIO.ReassignmentPlanPath(op.planDir, op.Topic.TopicName, isTargetPlan)
}

// waitBeforeRetry 在上下文允许时按仓库约定等待重试间隔。
func waitBeforeRetry(ctx context.Context) error {
	timer := time.NewTimer(retry.Delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// parseReassignmentVerification 对脚本状态输出作可重复解析，供单元测试和状态判断使用。
func parseReassignmentVerification(output string) (reassignmentVerification, error) {
	lower := strings.ToLower(output)
	state := reassignmentVerification{
		inProgress: strings.Contains(lower, "in progress"),
		completed:  strings.Contains(lower, "completed successfully"),
		output:     output,
	}
	if !state.inProgress && !state.completed {
		return state, errors.New("reassignment 状态输出不包含进行中或完成标记")
	}
	return state, nil
}
