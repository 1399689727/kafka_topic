// 本文件测试 broker reassignment 的纯规则与批次执行顺序。
package reassignment

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"kafka_topic/internal/app/ports"
	appTopics "kafka_topic/internal/app/topics"
	"kafka_topic/internal/domain/topic"
)

// reassignmentTopicAdminStub 为 broker 流程提供静态 topic 列表。
type reassignmentTopicAdminStub struct {
	allTopics map[string]*topic.Topic
}

// ListTopics 返回测试构造的 topic 元数据。
func (admin *reassignmentTopicAdminStub) ListTopics() (map[string]*topic.Topic, error) {
	return admin.allTopics, nil
}

// DeleteTopic 满足端口契约；这些 broker 分析测试不会删除 topic。
func (*reassignmentTopicAdminStub) DeleteTopic(string) error { return nil }

// CreateTopic 满足端口契约；这些 broker 分析测试不会创建 topic。
func (*reassignmentTopicAdminStub) CreateTopic(string, int32, int16) error { return nil }

// CreatePartitions 满足端口契约；这些 broker 分析测试不会修改 partition。
func (*reassignmentTopicAdminStub) CreatePartitions(string, int32) error { return nil }

// AlterTopicConfig 满足端口契约；这些 broker 分析测试不会修改配置。
func (*reassignmentTopicAdminStub) AlterTopicConfig(string, string, string) error { return nil }

// Close 满足端口契约；stub 不持有外部资源。
func (*reassignmentTopicAdminStub) Close() error { return nil }

var _ ports.TopicAdmin = (*reassignmentTopicAdminStub)(nil)

// fakeBrokerOperation 提供批次编排所需的 broker/topic 计划和分析结果。
type fakeBrokerOperation struct {
	available     string
	plans         map[string]topicReassignmentOperation
	analysis      []string
	summaryOutput *fakeReassignmentSummaryOutput
}

// fakeReassignmentSummaryOutput 接收计划摘要但不写终端。
type fakeReassignmentSummaryOutput struct {
	available string
	topics    []string
	calls     int
}

// PrintReassignmentSummary 满足摘要输出端口且不产生副作用。
func (output *fakeReassignmentSummaryOutput) PrintReassignmentSummary(available string, topics []string) error {
	output.available = available
	output.topics = append([]string(nil), topics...)
	output.calls++
	return nil
}

// fakeBrokerAdmin 返回测试准备的 broker 元数据并记录关闭次数。
type fakeBrokerAdmin struct {
	brokers    []topic.Broker
	closeCalls int
}

// DescribeBrokers 返回测试准备的 broker 元数据。
func (admin *fakeBrokerAdmin) DescribeBrokers() ([]topic.Broker, error) { return admin.brokers, nil }

// Close 记录管理端口关闭调用。
func (admin *fakeBrokerAdmin) Close() error {
	admin.closeCalls++
	return nil
}

// fakeBrokerOutput 记录应用用例传入的 broker 列表。
type fakeBrokerOutput struct {
	brokers []topic.Broker
}

// PrintBrokers 记录 broker 列表供测试断言。
func (output *fakeBrokerOutput) PrintBrokers(brokers []topic.Broker) error {
	output.brokers = append([]topic.Broker(nil), brokers...)
	return nil
}

// analyzeBroker 记录 broker 分析步骤。
func (op *fakeBrokerOperation) analyzeBroker() error {
	op.analysis = append(op.analysis, "broker")
	return nil
}

// analyzeInputTopics 记录 topic 分析步骤。
func (op *fakeBrokerOperation) analyzeInputTopics() error {
	op.analysis = append(op.analysis, "topics")
	return nil
}

// getAvailableBrokerIDs 返回测试用目标 broker 列表。
func (op *fakeBrokerOperation) getAvailableBrokerIDs() string { return op.available }

// getReassignmentSummaryOutput 返回测试用的空操作摘要端口。
func (op *fakeBrokerOperation) getReassignmentSummaryOutput() ports.ReassignmentSummaryOutput {
	if op.summaryOutput == nil {
		op.summaryOutput = &fakeReassignmentSummaryOutput{}
	}
	return op.summaryOutput
}

// getTopicPlans 返回测试用的 reassignment 计划。
func (op *fakeBrokerOperation) getTopicPlans() map[string]topicReassignmentOperation { return op.plans }

// fakeTopicOperation 记录单个 topic 的执行次序并可模拟失败。
type fakeTopicOperation struct {
	name  string
	order *[]string
	err   error
}

// shouldRun 在测试中启用实际执行阶段。
func (*fakeTopicOperation) shouldRun() bool { return true }

// loadCurrentPlan 记录读取当前计划。
func (op *fakeTopicOperation) loadCurrentPlan() error {
	*op.order = append(*op.order, op.name+" load")
	return nil
}

// buildTargetPlan 记录生成目标计划。
func (op *fakeTopicOperation) buildTargetPlan() error {
	*op.order = append(*op.order, op.name+" build")
	return nil
}

// writeTargetPlan 记录写入目标计划。
func (op *fakeTopicOperation) writeTargetPlan() error {
	*op.order = append(*op.order, op.name+" write")
	return nil
}

// executeReassignment 记录执行并返回配置的结果。
func (op *fakeTopicOperation) executeReassignment() error {
	*op.order = append(*op.order, op.name+" execute")
	return op.err
}

// TestRunTopicReassignmentsSortsAndAggregatesFailures 检查 topic 顺序稳定且错误完整汇总。
func TestRunTopicReassignmentsSortsAndAggregatesFailures(t *testing.T) {
	var order []string
	wantErr := errors.New("script failed")
	summaryOutput := &fakeReassignmentSummaryOutput{}
	op := &fakeBrokerOperation{
		available:     "1,2",
		summaryOutput: summaryOutput,
		plans: map[string]topicReassignmentOperation{
			"zeta":  &fakeTopicOperation{name: "zeta", order: &order, err: errors.New("verify failed")},
			"alpha": &fakeTopicOperation{name: "alpha", order: &order, err: wantErr},
		},
	}
	err := runTopicReassignments(context.Background(), op)
	if err == nil || !strings.Contains(err.Error(), "alpha: script failed; zeta: verify failed") {
		t.Fatalf("runTopicReassignments() error = %v, want both failures in sorted order", err)
	}
	if !reflect.DeepEqual(op.analysis, []string{"broker", "topics"}) {
		t.Fatalf("analysis order = %v", op.analysis)
	}
	if summaryOutput.calls != 1 || summaryOutput.available != "1,2" || !reflect.DeepEqual(summaryOutput.topics, []string{"alpha", "zeta"}) {
		t.Fatalf("summary output = %#v, want one sorted summary", summaryOutput)
	}
	wantOrder := []string{
		"alpha load", "alpha build", "alpha write", "alpha execute",
		"zeta load", "zeta build", "zeta write", "zeta execute",
	}
	if !reflect.DeepEqual(order, wantOrder) {
		t.Fatalf("topic operation order = %v, want %v", order, wantOrder)
	}
}

// TestQueryBrokersRunUsesInjectedPorts 检查 broker 查询只依赖应用端口并按 ID 输出。
func TestQueryBrokersRunUsesInjectedPorts(t *testing.T) {
	admin := &fakeBrokerAdmin{brokers: []topic.Broker{
		{BrokerID: 4, Addr: "broker-4:9092"},
		{BrokerID: 1, Addr: "broker-1:9092"},
	}}
	output := &fakeBrokerOutput{}
	factoryCalls := 0
	factory := func(context.Context, []string) (ports.BrokerAdmin, error) {
		factoryCalls++
		return admin, nil
	}
	if err := QueryBrokersRun(context.Background(), factory, output, "broker:9092"); err != nil {
		t.Fatalf("QueryBrokersRun() error = %v", err)
	}
	if factoryCalls != 1 || admin.closeCalls != 1 {
		t.Fatalf("factory calls = %d, close calls = %d, want 1 each", factoryCalls, admin.closeCalls)
	}
	if len(output.brokers) != 2 || output.brokers[0].BrokerID != 1 || output.brokers[1].BrokerID != 4 {
		t.Fatalf("broker output = %#v, want sorted IDs [1 4]", output.brokers)
	}
}

// TestRunTopicReassignmentsStopsWhenContextIsCanceled 检查取消后不开始 broker 查询。
func TestRunTopicReassignmentsStopsWhenContextIsCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	op := &fakeBrokerOperation{}
	if err := runTopicReassignments(ctx, op); !errors.Is(err, context.Canceled) {
		t.Fatalf("runTopicReassignments() error = %v, want context.Canceled", err)
	}
	if len(op.analysis) != 0 {
		t.Fatalf("analysis ran after cancellation: %v", op.analysis)
	}
}

// TestParseBrokerIDsTrimsSortsAndDeduplicates 检查 broker ID 列表规范化。
func TestParseBrokerIDsTrimsSortsAndDeduplicates(t *testing.T) {
	ids, err := parseBrokerIDs(" 3,1,3,2 ")
	if err != nil {
		t.Fatalf("parseBrokerIDs returned an error: %v", err)
	}
	if want := []int32{1, 2, 3}; !reflect.DeepEqual(ids, want) {
		t.Fatalf("parseBrokerIDs() = %v, want %v", ids, want)
	}
	for _, input := range []string{"", "1,,2", "-1", "x"} {
		if _, err := parseBrokerIDs(input); err == nil {
			t.Errorf("parseBrokerIDs(%q) accepted invalid input", input)
		}
	}
}

// TestTopicRequiresReplicaRepairChecksCapacity 检查迁移筛选同时考虑 broker 命中和容量。
func TestTopicRequiresReplicaRepairChecksCapacity(t *testing.T) {
	info := &topic.Topic{
		ShortTopic: topic.ShortTopic{ReplicationFactor: 2},
		PMs: map[int32]*topic.PartitionMetadata{
			0: {Replicas: []int32{1, 2}},
		},
	}
	if !topicRequiresReplicaRepair(info, map[int32]bool{1: false}, "2,3") {
		t.Fatal("topic with a removed broker and enough remaining brokers was not selected")
	}
	if topicRequiresReplicaRepair(info, map[int32]bool{1: true}, "2") {
		t.Fatal("topic was selected with fewer remaining brokers than its RF")
	}
	if topicRequiresReplicaRepair(info, map[int32]bool{3: true}, "1,2") {
		t.Fatal("topic without a removed replica was selected")
	}
}

// TestBrokerAdditionMatchesRequestedTopics 检查新增 broker 流程只为匹配到的 topic 建计划。
func TestBrokerAdditionMatchesRequestedTopics(t *testing.T) {
	admin := &reassignmentTopicAdminStub{allTopics: map[string]*topic.Topic{
		"orders":   {ShortTopic: topic.ShortTopic{TopicName: "orders"}},
		"payments": {ShortTopic: topic.ShortTopic{TopicName: "payments"}},
	}}
	op := &topicReplicaRebalanceAfterBrokerAddition{brokerReassignmentContext: brokerReassignmentContext{
		OpTopics:              appTopics.NewOpTopics(admin, nil),
		operationContextValue: context.Background(),
		availableBrokerIDs:    "1,2,3",
	}}
	op.InputTopicStr = "orders,missing"
	if err := op.analyzeInputTopics(); err != nil {
		t.Fatalf("analyzeInputTopics returned an error: %v", err)
	}
	if len(op.topicPlans) != 1 || op.topicPlans["orders"] == nil {
		t.Fatalf("topic plans = %v, want only orders", op.topicPlans)
	}
}

// TestBrokerRemovalFiltersTopicsByReplicaAndCapacity 检查移除 broker 流程只计划可迁移 topic。
func TestBrokerRemovalFiltersTopicsByReplicaAndCapacity(t *testing.T) {
	admin := &reassignmentTopicAdminStub{allTopics: map[string]*topic.Topic{
		"eligible": {
			ShortTopic: topic.ShortTopic{TopicName: "eligible", ReplicationFactor: 2},
			PMs:        map[int32]*topic.PartitionMetadata{0: {Replicas: []int32{1, 2}}},
		},
		"insufficient": {
			ShortTopic: topic.ShortTopic{TopicName: "insufficient", ReplicationFactor: 3},
			PMs:        map[int32]*topic.PartitionMetadata{0: {Replicas: []int32{1, 2, 3}}},
		},
		"unaffected": {
			ShortTopic: topic.ShortTopic{TopicName: "unaffected", ReplicationFactor: 2},
			PMs:        map[int32]*topic.PartitionMetadata{0: {Replicas: []int32{2, 3}}},
		},
	}}
	op := &topicReplicaRepairForBrokerRemoval{brokerReassignmentContext: brokerReassignmentContext{
		OpTopics:              appTopics.NewOpTopics(admin, nil),
		operationContextValue: context.Background(),
		availableBrokerIDs:    "2,3",
	}, brokersToRemove: map[int32]bool{1: false}}
	op.InputTopicStr = "*"
	if err := op.analyzeInputTopics(); err != nil {
		t.Fatalf("analyzeInputTopics returned an error: %v", err)
	}
	if len(op.topicPlans) != 1 || op.topicPlans["eligible"] == nil {
		t.Fatalf("topic plans = %v, want only eligible", op.topicPlans)
	}
}
