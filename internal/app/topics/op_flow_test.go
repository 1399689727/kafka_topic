// 本文件使用 fake adapter 验证 topic 用例入口、执行开关和查询输出。
package topics

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/domain/topic"
)

// recordingTopicAdmin 记录 topic 管理调用，避免用例测试连接真实 Kafka。
type recordingTopicAdmin struct {
	topics        map[string]*topic.Topic
	deleted       []string
	created       []string
	partitions    []string
	configUpdates []string
	deleteErr     error
	createErr     error
	closeErr      error
	closeCalls    int
	onWrite       func()
}

// ListTopics 返回测试准备的 topic 元数据。
func (a *recordingTopicAdmin) ListTopics() (map[string]*topic.Topic, error) {
	return a.topics, nil
}

// DeleteTopic 记录删除请求。
func (a *recordingTopicAdmin) DeleteTopic(name string) error {
	a.deleted = append(a.deleted, name)
	if a.onWrite != nil {
		a.onWrite()
	}
	return a.deleteErr
}

// CreateTopic 记录创建请求。
func (a *recordingTopicAdmin) CreateTopic(name string, _ int32, _ int16) error {
	a.created = append(a.created, name)
	if a.onWrite != nil {
		a.onWrite()
	}
	return a.createErr
}

// CreatePartitions 记录增加 partition 数量的请求。
func (a *recordingTopicAdmin) CreatePartitions(name string, _ int32) error {
	a.partitions = append(a.partitions, name)
	if a.onWrite != nil {
		a.onWrite()
	}
	return nil
}

// AlterTopicConfig 记录 topic 配置修改请求。
func (a *recordingTopicAdmin) AlterTopicConfig(name, _, _ string) error {
	a.configUpdates = append(a.configUpdates, name)
	if a.onWrite != nil {
		a.onWrite()
	}
	return nil
}

// Close 满足 topic 管理端口的资源释放契约。
func (a *recordingTopicAdmin) Close() error {
	a.closeCalls++
	return a.closeErr
}

// recordingTopicOutput 保存输出端口收到的结果，供查询用例断言。
type recordingTopicOutput struct {
	topics map[string]*topic.Topic
	detail bool
}

// PrintTopics 记录输出结果和详情开关。
func (o *recordingTopicOutput) PrintTopics(topics map[string]*topic.Topic, detail bool) error {
	o.topics = topics
	o.detail = detail
	return nil
}

// newRecordingTopicAdmin 构造固定返回 fake 管理端口的客户端工厂。
func newRecordingTopicAdmin(admin ports.TopicAdmin) ports.TopicAdminFactory {
	return func(context.Context, []string) (ports.TopicAdmin, error) {
		return admin, nil
	}
}

// TestQueryTopicsRunFiltersAndPassesOutput 检查查询匹配、详情参数和返回结果。
func TestQueryTopicsRunFiltersAndPassesOutput(t *testing.T) {
	orders := &topic.Topic{ShortTopic: topic.ShortTopic{TopicName: "orders", NumPartitions: 2}}
	admin := &recordingTopicAdmin{topics: map[string]*topic.Topic{
		"orders":   orders,
		"payments": {ShortTopic: topic.ShortTopic{TopicName: "payments"}},
	}}
	output := &recordingTopicOutput{}
	got, err := QueryTopicsRun(context.Background(), newRecordingTopicAdmin(admin), output, "broker:9092", "orders*", true)
	if err != nil {
		t.Fatalf("QueryTopicsRun returned an error: %v", err)
	}
	if !reflect.DeepEqual(got.ExistTP, map[string]*topic.Topic{"orders": orders}) {
		t.Fatalf("matched topics = %#v, want only orders", got.ExistTP)
	}
	if !reflect.DeepEqual(output.topics, got.ExistTP) || !output.detail {
		t.Fatalf("output received topics=%#v detail=%v", output.topics, output.detail)
	}
}

// TestTopicRunFalseDoesNotWrite 检查三个变更命令的预演模式不会调用 Kafka 写操作。
func TestTopicRunFalseDoesNotWrite(t *testing.T) {
	admin := newRecordingAdminWithExistingTopic()
	factory := newRecordingTopicAdmin(admin)
	output := &recordingTopicOutput{}
	ctx := context.Background()

	calls := []struct {
		name string
		run  func() error
	}{
		{name: "drop", run: func() error {
			return DropTopicsRun(ctx, factory, output, "broker:9092", " orders ", false)
		}},
		{name: "create", run: func() error {
			return CreateTopicsRun(ctx, factory, output, "broker:9092", "new-topic", 2, 1, false)
		}},
		{name: "modify", run: func() error {
			return ModifyTopicsRun(ctx, factory, output, "broker:9092", "orders", "partition:3", false)
		}},
	}
	for _, call := range calls {
		t.Run(call.name, func(t *testing.T) {
			if err := call.run(); err != nil {
				t.Fatalf("operation returned an error: %v", err)
			}
			if len(admin.deleted)+len(admin.created)+len(admin.partitions)+len(admin.configUpdates) != 0 {
				t.Fatalf("dry run performed writes: deleted=%v created=%v partitions=%v configs=%v", admin.deleted, admin.created, admin.partitions, admin.configUpdates)
			}
		})
	}
}

// TestTopicRunTrueWritesNormalizedNames 检查执行模式使用规范化名称执行对应写操作。
func TestTopicRunTrueWritesNormalizedNames(t *testing.T) {
	admin := newRecordingAdminWithExistingTopic()
	factory := newRecordingTopicAdmin(admin)
	output := &recordingTopicOutput{}
	ctx := context.Background()

	if err := DropTopicsRun(ctx, factory, output, "broker:9092", " orders, orders ", true); err != nil {
		t.Fatalf("DropTopicsRun returned an error: %v", err)
	}
	if !reflect.DeepEqual(admin.deleted, []string{"orders"}) {
		t.Fatalf("deleted topics = %v, want [orders]", admin.deleted)
	}

	if err := CreateTopicsRun(ctx, factory, output, "broker:9092", " new-topic ", 2, 1, true); err != nil {
		t.Fatalf("CreateTopicsRun returned an error: %v", err)
	}
	if !reflect.DeepEqual(admin.created, []string{"new-topic"}) {
		t.Fatalf("created topics = %v, want [new-topic]", admin.created)
	}

	if err := ModifyTopicsRun(ctx, factory, output, "broker:9092", "orders", "partition:3", true); err != nil {
		t.Fatalf("ModifyTopicsRun returned an error: %v", err)
	}
	if !reflect.DeepEqual(admin.partitions, []string{"orders"}) {
		t.Fatalf("partition updates = %v, want [orders]", admin.partitions)
	}

	if err := ModifyTopicsRun(ctx, factory, output, "broker:9092", "orders", "retention_ms:1000", true); err != nil {
		t.Fatalf("ModifyTopicsRun returned an error: %v", err)
	}
	if !reflect.DeepEqual(admin.configUpdates, []string{"orders"}) {
		t.Fatalf("config updates = %v, want [orders]", admin.configUpdates)
	}
}

// TestTopicWriteLoopsStopAfterCancellation 检查批量写操作取消后不再启动后续写请求。
func TestTopicWriteLoopsStopAfterCancellation(t *testing.T) {
	for _, testCase := range []struct {
		name  string
		run   func(context.Context, ports.TopicAdminFactory, ports.TopicOutput) error
		count func(*recordingTopicAdmin) int
	}{
		{
			name: "delete",
			run: func(ctx context.Context, factory ports.TopicAdminFactory, output ports.TopicOutput) error {
				return DropTopicsRun(ctx, factory, output, "broker:9092", "a,b", true)
			},
			count: func(admin *recordingTopicAdmin) int { return len(admin.deleted) },
		},
		{
			name: "create",
			run: func(ctx context.Context, factory ports.TopicAdminFactory, output ports.TopicOutput) error {
				return CreateTopicsRun(ctx, factory, output, "broker:9092", "a,b", 2, 1, true)
			},
			count: func(admin *recordingTopicAdmin) int { return len(admin.created) },
		},
		{
			name: "increase partitions",
			run: func(ctx context.Context, factory ports.TopicAdminFactory, output ports.TopicOutput) error {
				return ModifyTopicsRun(ctx, factory, output, "broker:9092", "a,b", "partition:3", true)
			},
			count: func(admin *recordingTopicAdmin) int { return len(admin.partitions) },
		},
		{
			name: "alter config",
			run: func(ctx context.Context, factory ports.TopicAdminFactory, output ports.TopicOutput) error {
				return ModifyTopicsRun(ctx, factory, output, "broker:9092", "a,b", "retention_ms:1000", true)
			},
			count: func(admin *recordingTopicAdmin) int { return len(admin.configUpdates) },
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			admin := &recordingTopicAdmin{topics: map[string]*topic.Topic{
				"a": {ShortTopic: topic.ShortTopic{TopicName: "a", NumPartitions: 1}},
				"b": {ShortTopic: topic.ShortTopic{TopicName: "b", NumPartitions: 1}},
			}}
			if testCase.name == "create" {
				admin.topics = map[string]*topic.Topic{}
			}
			admin.onWrite = cancel
			err := testCase.run(ctx, newRecordingTopicAdmin(admin), &recordingTopicOutput{})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("operation error = %v, want context.Canceled", err)
			}
			if got := testCase.count(admin); got != 1 {
				t.Fatalf("write call count = %d, want 1", got)
			}
		})
	}
}

// TestInvalidTopicNamesDoNotCreateAdmin 检查名称校验失败时不会创建 Kafka 客户端。
func TestInvalidTopicNamesDoNotCreateAdmin(t *testing.T) {
	factoryCalls := 0
	factory := func(context.Context, []string) (ports.TopicAdmin, error) {
		factoryCalls++
		return newRecordingAdminWithExistingTopic(), nil
	}
	output := &recordingTopicOutput{}
	if err := DropTopicsRun(context.Background(), factory, output, "broker:9092", "orders,*", true); err == nil {
		t.Fatal("DropTopicsRun accepted a wildcard topic name")
	}
	if factoryCalls != 0 {
		t.Fatalf("admin factory calls = %d, want 0", factoryCalls)
	}
}

// TestInvalidOperationArgumentsDoNotCreateAdmin 检查操作参数错误时不会连接 Kafka。
func TestInvalidOperationArgumentsDoNotCreateAdmin(t *testing.T) {
	factoryCalls := 0
	factory := func(context.Context, []string) (ports.TopicAdmin, error) {
		factoryCalls++
		return newRecordingAdminWithExistingTopic(), nil
	}
	output := &recordingTopicOutput{}
	ctx := context.Background()
	if err := CreateTopicsRun(ctx, factory, output, "broker:9092", "orders", 0, 1, true); err == nil {
		t.Fatal("CreateTopicsRun accepted zero partitions")
	}
	if err := ModifyTopicsRun(ctx, factory, output, "broker:9092", "orders", "rf:3", true); err == nil {
		t.Fatal("ModifyTopicsRun accepted an unsupported attribute")
	}
	if factoryCalls != 0 {
		t.Fatalf("admin factory calls = %d, want 0", factoryCalls)
	}
}

// TestInvalidKafkaServersDoNotCreateAdmin 检查 topic 入口会在创建客户端前校验 Kafka 地址。
func TestInvalidKafkaServersDoNotCreateAdmin(t *testing.T) {
	factoryCalls := 0
	factory := func(context.Context, []string) (ports.TopicAdmin, error) {
		factoryCalls++
		return newRecordingAdminWithExistingTopic(), nil
	}
	output := &recordingTopicOutput{}
	ctx := context.Background()
	checks := []func() error{
		func() error { return DropTopicsRun(ctx, factory, output, "broker:9092,,other:9092", "orders", true) },
		func() error {
			return CreateTopicsRun(ctx, factory, output, "broker:9092,,other:9092", "orders", 2, 1, true)
		},
		func() error {
			return ModifyTopicsRun(ctx, factory, output, "broker:9092,,other:9092", "orders", "partition:3", true)
		},
		func() error {
			_, err := QueryTopicsRun(ctx, factory, output, "broker:9092,,other:9092", "orders", false)
			return err
		},
	}
	for _, check := range checks {
		if err := check(); err == nil {
			t.Fatal("invalid Kafka server list returned no error")
		}
	}
	if factoryCalls != 0 {
		t.Fatalf("admin factory calls = %d, want 0", factoryCalls)
	}
}

// TestTopicAdminCloseErrorIsReturned 检查 topic Admin 关闭失败会传递给调用方。
func TestTopicAdminCloseErrorIsReturned(t *testing.T) {
	wantErr := errors.New("close failed")
	admin := newRecordingAdminWithExistingTopic()
	admin.closeErr = wantErr
	_, err := QueryTopicsRun(context.Background(), newRecordingTopicAdmin(admin), &recordingTopicOutput{}, "broker:9092", "orders", false)
	if !errors.Is(err, wantErr) {
		t.Fatalf("QueryTopicsRun error = %v, want wrapped close error", err)
	}
	if admin.closeCalls != 1 {
		t.Fatalf("Close call count = %d, want 1", admin.closeCalls)
	}
}

// TestTopicWritesRecognizeTypedExistenceErrors 检查幂等处理使用应用端口错误类型。
func TestTopicWritesRecognizeTypedExistenceErrors(t *testing.T) {
	deleteAdmin := newRecordingAdminWithExistingTopic()
	deleteAdmin.deleteErr = ports.ErrTopicNotFound
	if err := DropTopicsRun(context.Background(), newRecordingTopicAdmin(deleteAdmin), &recordingTopicOutput{}, "broker:9092", "orders", true); err != nil {
		t.Fatalf("DropTopicsRun error = %v", err)
	}
	createAdmin := &recordingTopicAdmin{topics: map[string]*topic.Topic{}, createErr: ports.ErrTopicAlreadyExists}
	if err := CreateTopicsRun(context.Background(), newRecordingTopicAdmin(createAdmin), &recordingTopicOutput{}, "broker:9092", "orders", 2, 1, true); err != nil {
		t.Fatalf("CreateTopicsRun error = %v", err)
	}
}

// TestDropRunAggregatesFailures 检查批量删除错误包含全部 topic 并保持稳定顺序。
func TestDropRunAggregatesFailures(t *testing.T) {
	admin := &recordingTopicAdmin{
		topics: map[string]*topic.Topic{
			"zeta":  {ShortTopic: topic.ShortTopic{TopicName: "zeta"}},
			"alpha": {ShortTopic: topic.ShortTopic{TopicName: "alpha"}},
		},
		deleteErr: errors.New("denied"),
	}
	err := DropTopicsRun(context.Background(), newRecordingTopicAdmin(admin), &recordingTopicOutput{}, "broker:9092", "zeta,alpha", true)
	if err == nil || err.Error() != "删除 topic失败: alpha: denied; zeta: denied" {
		t.Fatalf("DropTopicsRun error = %v", err)
	}
	if !reflect.DeepEqual(admin.deleted, []string{"alpha", "zeta"}) {
		t.Fatalf("deleted topics = %v, want [alpha zeta]", admin.deleted)
	}
}

// newRecordingAdminWithExistingTopic 返回包含 orders 的 fake topic 管理端口。
func newRecordingAdminWithExistingTopic() *recordingTopicAdmin {
	return &recordingTopicAdmin{topics: map[string]*topic.Topic{
		"orders": {ShortTopic: topic.ShortTopic{TopicName: "orders", NumPartitions: 2, ReplicationFactor: 1}},
	}}
}
