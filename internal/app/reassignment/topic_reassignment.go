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
	topic.Topic // 当前处理的 topic 元数据。

	currentPlan    reassignmentPlan // Kafka 当前生成的副本分配计划。
	targetPlan     reassignmentPlan // 本次操作要提交的目标副本分配计划。
	targetPlanPath string           // 目标 reassignment 计划文件路径。

	brokers            map[int32]*topic.Broker // 按 broker ID 索引的集群 broker 信息。
	availableBrokerIDs string                  // 可用于目标分配的 broker ID 逗号分隔列表。

	runEnabled            bool                      // 是否执行实际 reassignment。
	operationContextValue context.Context           // 调用方传入的操作上下文。
	zookeeperAddress      string                    // Kafka reassignment 脚本连接的 ZooKeeper 地址。
	scriptPath            string                    // Kafka reassignment 脚本路径。
	planDir               string                    // reassignment 计划文件保存目录。
	reassignmentIO        ports.TopicReassignmentIO // 脚本和计划文件的 I/O 适配器。
}

// partitionAssignment 对应 Kafka reassignment JSON 中一个 partition 的目标分配。
type partitionAssignment struct {
	Topic     string   `json:"topic"`     // reassignment 所属的 topic 名称。
	Partition int      `json:"partition"` // 要调整的 partition 编号。
	Replica   []int32  `json:"replicas"`  // partition 的目标副本 broker ID 列表。
	LogDirs   []string `json:"log_dirs"`  // 与目标副本对应的日志目录列表。
}

// reassignmentPlan 对应 Kafka reassignment JSON 文件。
type reassignmentPlan struct {
	Version    int                   `json:"version"`    // Kafka reassignment JSON 格式版本。
	Partitions []partitionAssignment `json:"partitions"` // 各 partition 的目标副本分配。
}

// shouldRun 返回当前操作是否允许执行实际的 reassignment。
func (op *topicReassignment) shouldRun() bool { return op.runEnabled }

// executeReassignment 调用 Kafka 脚本并轮询执行结果。
func (op *topicReassignment) executeReassignment() error {
	ctx, cancel := context.WithTimeout(op.operationContext(), reassignmentTimeout)
	defer cancel()
	// kafka-reassign-partitions.sh --zookeeper <zookeeper-host:port> --reassignment-json-file <target-plan.json> --execute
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
		if waitErr := waitBeforeStatusVerification(ctx); waitErr != nil {
			return fmt.Errorf("执行 reassignment 失败，无法等待状态核验: %v; %w", firstErr, waitErr)
		}
		state, verifyErr := op.verifyReassignment(ctx)
		if verifyErr != nil {
			return fmt.Errorf("执行 reassignment 失败: %v; 检查当前状态失败: %w", firstErr, verifyErr)
		}
		if state.completed && !state.inProgress {
			logger.Info("reassignment 已完成:", op.targetPlanPath)
			return nil
		}
		if !state.inProgress {
			return fmt.Errorf("reassignment execute 失败且核验未发现迁移运行；不会自动重试: %w", firstErr)
		}
		logger.Info("reassignment 已启动；不重复提交 execute 命令")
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
	// kafka-reassign-partitions.sh --zookeeper <zookeeper-host:port> --reassignment-json-file <target-plan.json> --verify
	args := []string{
		"--zookeeper", op.zookeeperAddress,
		"--reassignment-json-file", op.targetPlanPath,
		"--verify",
	}
	var output string
	err := retry.DoReadOnly(ctx, "查询 reassignment 状态", func() error {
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
	inProgress bool   // 输出是否表明 reassignment 仍在进行。
	completed  bool   // 输出是否表明 reassignment 已成功完成。
	output     string // Kafka verify 命令的原始输出。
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
			Topic string `json:"topic"` // 本次生成计划所选的 topic 名称。
		} `json:"topics"` // 参与生成 reassignment 计划的 topic 列表。
		Version int `json:"version"` // Kafka topic 选择文件格式版本。
	}{Version: 1}
	selection.Topics = []struct {
		Topic string `json:"topic"` // 本次生成计划所选的 topic 名称。
	}{{Topic: op.Topic.TopicName}}
	selectionJSON, err := json.MarshalIndent(selection, "", "  ")
	if err != nil {
		return fmt.Errorf("编码 topic 选择文件: %w", err)
	}
	if err := op.reassignmentIO.WriteReassignmentPlan(planPath, selectionJSON); err != nil {
		return err
	}
	logger.Info("生成 reassignment 计划:", op.Topic.TopicName)
	// kafka-reassign-partitions.sh --zookeeper <zookeeper-host:port> --topics-to-move-json-file <topic-selection.json> --broker-list <broker-id-list> --generate
	args := []string{
		"--zookeeper", op.zookeeperAddress,
		"--topics-to-move-json-file", planPath,
		"--broker-list", op.availableBrokerIDs,
		"--generate",
	}
	ctx, cancel := context.WithTimeout(op.operationContext(), 2*time.Minute)
	defer cancel()
	var output string
	err = retry.DoReadOnly(ctx, "生成 reassignment 计划", func() error {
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

// waitBeforeStatusVerification 等待短暂间隔后再核对 execute 的远端状态。
func waitBeforeStatusVerification(ctx context.Context) error {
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
	if strings.Contains(lower, "no reassignment in progress") {
		return reassignmentVerification{output: output}, errors.New("reassignment 当前未运行")
	}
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
