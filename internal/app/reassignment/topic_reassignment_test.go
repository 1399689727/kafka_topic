// 本文件测试 reassignment 状态输出解析和执行超时常量。
package reassignment

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/domain/topic"
)

// executeFailureIO 模拟 execute 请求失败但 verify 显示已完成的远程结果。
type executeFailureIO struct {
	executeCalls int
	verifyCalls  int
	verifyOutput string
	onVerify     func()
}

// RunReassignmentScript 记录 execute 次数，并为 verify 返回已完成状态。
func (io *executeFailureIO) RunReassignmentScript(_ context.Context, _ string, args ...string) (string, error) {
	if len(args) > 0 && args[len(args)-1] == "--execute" {
		io.executeCalls++
		return "", errors.New("connection reset")
	}
	if len(args) > 0 && args[len(args)-1] == "--verify" {
		io.verifyCalls++
		if io.onVerify != nil {
			io.onVerify()
		}
		if io.verifyOutput != "" {
			return io.verifyOutput, nil
		}
		return "Reassignment completed successfully", nil
	}
	return "", errors.New("unexpected script arguments")
}

// ReassignmentPlanPath 返回测试用计划路径。
func (*executeFailureIO) ReassignmentPlanPath(_, _ string, _ bool) (string, error) {
	return "plan.json", nil
}

// WriteReassignmentPlan 在测试中不写入本地文件。
func (*executeFailureIO) WriteReassignmentPlan(string, []byte) error { return nil }

var _ ports.TopicReassignmentIO = (*executeFailureIO)(nil)

// planTestIO 模拟 Kafka 脚本和计划文件端口，并记录调用副作用。
type planTestIO struct {
	generateOutput string
	verifyOutput   string
	cancelOnVerify context.CancelFunc
	writeErr       error
	writeErrAt     int
	writtenPaths   []string
	writeCalls     int
	verifyCalls    int
	generateCalls  int
	executeCalls   int
}

// RunReassignmentScript 为计划生成、执行和状态查询提供可配置结果。
func (io *planTestIO) RunReassignmentScript(_ context.Context, _ string, args ...string) (string, error) {
	if len(args) == 0 {
		return "", errors.New("script arguments are empty")
	}
	switch args[len(args)-1] {
	case "--generate":
		io.generateCalls++
		return io.generateOutput, nil
	case "--execute":
		io.executeCalls++
		return "execute accepted", nil
	case "--verify":
		io.verifyCalls++
		if io.cancelOnVerify != nil {
			io.cancelOnVerify()
		}
		if io.verifyOutput != "" {
			return io.verifyOutput, nil
		}
		return "Reassignment completed successfully", nil
	default:
		return "", errors.New("unexpected script command")
	}
}

// ReassignmentPlanPath 返回区分当前计划和目标计划的测试路径。
func (*planTestIO) ReassignmentPlanPath(_, topicName string, isTarget bool) (string, error) {
	if isTarget {
		return "target_" + topicName + ".json", nil
	}
	return "current_" + topicName + ".json", nil
}

// WriteReassignmentPlan 记录文件写入并返回配置的模拟错误。
func (io *planTestIO) WriteReassignmentPlan(path string, _ []byte) error {
	io.writtenPaths = append(io.writtenPaths, path)
	io.writeCalls++
	if io.writeErr != nil && (io.writeErrAt == 0 || io.writeErrAt == io.writeCalls) {
		return io.writeErr
	}
	return nil
}

var _ ports.TopicReassignmentIO = (*planTestIO)(nil)

// TestParseVerifyOutputRecognizesStates 检查 Kafka verify 输出状态识别。
func TestParseVerifyOutputRecognizesStates(t *testing.T) {
	state, err := parseReassignmentVerification("Reassignment of partition foo-0 is in progress")
	if err != nil || !state.inProgress || state.completed {
		t.Fatalf("unexpected in-progress result: state=%+v err=%v", state, err)
	}
	state, err = parseReassignmentVerification("Reassignment completed successfully")
	if err != nil || state.inProgress || !state.completed {
		t.Fatalf("unexpected completed result: state=%+v err=%v", state, err)
	}
}

// TestParseVerifyOutputRejectsUnknownState 检查未知输出会作为解析错误返回。
func TestParseVerifyOutputRejectsUnknownState(t *testing.T) {
	if _, err := parseReassignmentVerification("unexpected Kafka output"); err == nil {
		t.Fatal("parseReassignmentVerification accepted an unknown state")
	}
}

// TestParseVerifyOutputRejectsNoProgressPhrase 防止否定句被误判为进行中。
func TestParseVerifyOutputRejectsNoProgressPhrase(t *testing.T) {
	state, err := parseReassignmentVerification("There is no reassignment in progress")
	if err == nil || state.inProgress {
		t.Fatalf("negative status was misclassified: state=%+v err=%v", state, err)
	}
}

// TestExecuteFailureDoesNotResubmitCommand 检查 execute 失败后只核验，不再次提交。
func TestExecuteFailureDoesNotResubmitCommand(t *testing.T) {
	io := &executeFailureIO{}
	op := &topicReassignment{
		Topic:                 topic.Topic{ShortTopic: topic.ShortTopic{TopicName: "orders"}},
		operationContextValue: context.Background(),
		zookeeperAddress:      "zk:2181",
		targetPlanPath:        "plan.json",
		reassignmentIO:        io,
	}
	if err := op.executeReassignment(); err != nil {
		t.Fatalf("executeReassignment returned an error: %v", err)
	}
	if io.executeCalls != 1 {
		t.Fatalf("execute call count = %d, want 1", io.executeCalls)
	}
	if io.verifyCalls != 1 {
		t.Fatalf("verify call count = %d, want 1", io.verifyCalls)
	}
}

// TestExecuteFailureWithRemoteProgressDoesNotResubmit 检查远端已启动时不重发 execute。
func TestExecuteFailureWithRemoteProgressDoesNotResubmit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	io := &executeFailureIO{
		verifyOutput: "Reassignment of partition orders-0 is in progress",
		onVerify:     cancel,
	}
	op := &topicReassignment{
		Topic:                 topic.Topic{ShortTopic: topic.ShortTopic{TopicName: "orders"}},
		operationContextValue: ctx,
		zookeeperAddress:      "zk:2181",
		targetPlanPath:        "plan.json",
		reassignmentIO:        io,
	}
	if err := op.executeReassignment(); !errors.Is(err, context.Canceled) {
		t.Fatalf("executeReassignment() error = %v, want context.Canceled", err)
	}
	if io.executeCalls != 1 || io.verifyCalls != 1 {
		t.Fatalf("execute/verify calls = %d/%d, want 1/1", io.executeCalls, io.verifyCalls)
	}
}

// TestExecuteFailureWithNoProgressDoesNotResubmit 检查无迁移状态下不重发 execute。
func TestExecuteFailureWithNoProgressDoesNotResubmit(t *testing.T) {
	io := &executeFailureIO{verifyOutput: "There is no reassignment in progress"}
	op := &topicReassignment{
		Topic:                 topic.Topic{ShortTopic: topic.ShortTopic{TopicName: "orders"}},
		operationContextValue: context.Background(),
		zookeeperAddress:      "zk:2181",
		targetPlanPath:        "plan.json",
		reassignmentIO:        io,
	}
	if err := op.executeReassignment(); err == nil {
		t.Fatal("executeReassignment returned no error for an unstarted reassignment")
	}
	if io.executeCalls != 1 {
		t.Fatalf("execute call count = %d, want 1", io.executeCalls)
	}
	if io.verifyCalls != 1 {
		t.Fatalf("verify call count = %d, want 1", io.verifyCalls)
	}
}

// TestExecuteFailureWithUnknownStatusDoesNotResubmit 检查未知状态下返回错误且不重发。
func TestExecuteFailureWithUnknownStatusDoesNotResubmit(t *testing.T) {
	io := &executeFailureIO{verifyOutput: "unexpected Kafka output"}
	op := &topicReassignment{
		Topic:                 topic.Topic{ShortTopic: topic.ShortTopic{TopicName: "orders"}},
		operationContextValue: context.Background(),
		zookeeperAddress:      "zk:2181",
		targetPlanPath:        "plan.json",
		reassignmentIO:        io,
	}
	if err := op.executeReassignment(); err == nil {
		t.Fatal("executeReassignment returned no error for an unknown remote status")
	}
	if io.executeCalls != 1 || io.verifyCalls != 1 {
		t.Fatalf("execute/verify calls = %d/%d, want 1/1", io.executeCalls, io.verifyCalls)
	}
}

// TestRunTopicReassignmentDryRunWritesPlanWithoutExecuting 检查预演只生成并写入计划。
func TestRunTopicReassignmentDryRunWritesPlanWithoutExecuting(t *testing.T) {
	io := &planTestIO{generateOutput: "Proposed partition reassignment configuration\n{\"version\":1,\"partitions\":[{\"topic\":\"orders\",\"partition\":0,\"replicas\":[1,2],\"log_dirs\":[\"any\",\"any\"]}]}"}
	op := &topicReassignment{
		Topic:                 topic.Topic{ShortTopic: topic.ShortTopic{TopicName: "orders"}},
		operationContextValue: context.Background(),
		availableBrokerIDs:    "1,2",
		zookeeperAddress:      "zk:2181",
		reassignmentIO:        io,
	}
	if err := runTopicReassignment(op); err != nil {
		t.Fatalf("runTopicReassignment() returned an error: %v", err)
	}
	if io.generateCalls != 1 || io.executeCalls != 0 {
		t.Fatalf("generate/execute calls = %d/%d, want 1/0", io.generateCalls, io.executeCalls)
	}
	if want := []string{"current_orders.json", "target_orders.json"}; !reflect.DeepEqual(io.writtenPaths, want) {
		t.Fatalf("written paths = %v, want %v", io.writtenPaths, want)
	}
}

// TestRunTopicReassignmentExecutesAndVerifies 检查 run 开启时执行一次并确认完成状态。
func TestRunTopicReassignmentExecutesAndVerifies(t *testing.T) {
	io := &planTestIO{generateOutput: "Proposed partition reassignment configuration\n{\"version\":1,\"partitions\":[{\"topic\":\"orders\",\"partition\":0,\"replicas\":[1,2],\"log_dirs\":[\"any\",\"any\"]}]}"}
	op := &topicReassignment{
		Topic:                 topic.Topic{ShortTopic: topic.ShortTopic{TopicName: "orders"}},
		operationContextValue: context.Background(),
		availableBrokerIDs:    "1,2",
		zookeeperAddress:      "zk:2181",
		runEnabled:            true,
		reassignmentIO:        io,
	}
	if err := runTopicReassignment(op); err != nil {
		t.Fatalf("runTopicReassignment() returned an error: %v", err)
	}
	if io.executeCalls != 1 || io.verifyCalls != 1 {
		t.Fatalf("execute/verify calls = %d/%d, want 1/1", io.executeCalls, io.verifyCalls)
	}
}

// TestExecuteReassignmentStopsWhenContextIsCanceled 检查轮询中取消会立即结束。
func TestExecuteReassignmentStopsWhenContextIsCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	io := &planTestIO{
		verifyOutput:   "Reassignment of partition orders-0 is in progress",
		cancelOnVerify: cancel,
	}
	op := &topicReassignment{
		Topic:                 topic.Topic{ShortTopic: topic.ShortTopic{TopicName: "orders"}},
		operationContextValue: ctx,
		zookeeperAddress:      "zk:2181",
		targetPlanPath:        "plan.json",
		reassignmentIO:        io,
	}
	if err := op.executeReassignment(); !errors.Is(err, context.Canceled) {
		t.Fatalf("executeReassignment() error = %v, want context.Canceled", err)
	}
	if io.executeCalls != 1 {
		t.Fatalf("execute call count = %d, want 1", io.executeCalls)
	}
}

// TestLoadCurrentPlanRejectsInvalidScriptOutput 检查计划输出标记、JSON 和空计划校验。
func TestLoadCurrentPlanRejectsInvalidScriptOutput(t *testing.T) {
	outputs := []string{
		"unexpected output",
		"Proposed partition reassignment configuration\n{invalid}",
		"Proposed partition reassignment configuration\n{\"version\":1,\"partitions\":[]}",
	}
	for _, output := range outputs {
		t.Run(output, func(t *testing.T) {
			op := &topicReassignment{
				Topic:                 topic.Topic{ShortTopic: topic.ShortTopic{TopicName: "orders"}},
				operationContextValue: context.Background(),
				availableBrokerIDs:    "1,2",
				zookeeperAddress:      "zk:2181",
				reassignmentIO:        &planTestIO{generateOutput: output},
			}
			if err := op.loadCurrentPlan(); err == nil {
				t.Fatalf("loadCurrentPlan accepted output %q", output)
			}
		})
	}
}

// TestLoadCurrentPlanStopsWhenSelectionWriteFails 检查本地计划写入失败时不调用脚本。
func TestLoadCurrentPlanStopsWhenSelectionWriteFails(t *testing.T) {
	io := &planTestIO{writeErr: errors.New("disk full")}
	op := &topicReassignment{
		Topic:                 topic.Topic{ShortTopic: topic.ShortTopic{TopicName: "orders"}},
		operationContextValue: context.Background(),
		availableBrokerIDs:    "1,2",
		zookeeperAddress:      "zk:2181",
		reassignmentIO:        io,
	}
	if err := op.loadCurrentPlan(); err == nil {
		t.Fatal("loadCurrentPlan returned no error after selection file write failed")
	}
	if io.generateCalls != 0 {
		t.Fatalf("generate call count = %d, want 0", io.generateCalls)
	}
}

// TestRunTopicReassignmentStopsWhenTargetPlanWriteFails 检查目标计划写入失败时不执行迁移。
func TestRunTopicReassignmentStopsWhenTargetPlanWriteFails(t *testing.T) {
	io := &planTestIO{
		generateOutput: "Proposed partition reassignment configuration\n{\"version\":1,\"partitions\":[{\"topic\":\"orders\",\"partition\":0,\"replicas\":[1,2],\"log_dirs\":[\"any\",\"any\"]}]}",
		writeErr:       errors.New("disk full"),
		writeErrAt:     2,
	}
	op := &topicReassignment{
		Topic:                 topic.Topic{ShortTopic: topic.ShortTopic{TopicName: "orders"}},
		operationContextValue: context.Background(),
		availableBrokerIDs:    "1,2",
		zookeeperAddress:      "zk:2181",
		runEnabled:            true,
		reassignmentIO:        io,
	}
	if err := runTopicReassignment(op); err == nil {
		t.Fatal("runTopicReassignment returned no error after target plan write failed")
	}
	if io.executeCalls != 0 {
		t.Fatalf("execute call count = %d, want 0", io.executeCalls)
	}
}

// TestReassignmentTimeoutMatchesSDD 检查轮询上限与 SDD 规定的十分钟一致。
func TestReassignmentTimeoutMatchesSDD(t *testing.T) {
	if reassignmentTimeout != 10*time.Minute {
		t.Fatalf("reassignmentTimeout = %s, want 10m", reassignmentTimeout)
	}
}
