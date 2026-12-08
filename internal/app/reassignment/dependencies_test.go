// 本文件测试 reassignment 公共参数校验和 Kafka Admin 生命周期。
package reassignment

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/domain/topic"
)

// trackedAdmin 记录 Admin 关闭次数并可模拟关闭错误。
type trackedAdmin struct {
	closeCalls int
	closeErr   error
}

// reassignmentTopicOutputStub 满足 reassignment 输入校验测试所需的 topic 输出端口。
type reassignmentTopicOutputStub struct{}

// PrintTopics 在参数校验测试中不产生输出。
func (reassignmentTopicOutputStub) PrintTopics(map[string]*topic.Topic, bool) error { return nil }

// reassignmentSummaryOutputStub 满足 reassignment 输入校验测试所需的计划摘要端口。
type reassignmentSummaryOutputStub struct{}

// PrintReassignmentSummary 在参数校验测试中不产生输出。
func (reassignmentSummaryOutputStub) PrintReassignmentSummary(string, []string) error { return nil }

// Close 记录关闭调用并返回配置的错误。
func (admin *trackedAdmin) Close() error {
	admin.closeCalls++
	return admin.closeErr
}

// TestParseKafkaServersNormalizesAndRejectsEmptyEntries 检查 server 地址清理与空项拒绝。
func TestParseKafkaServersNormalizesAndRejectsEmptyEntries(t *testing.T) {
	servers, err := parseKafkaServers(" kafka-a:9092, kafka-b:9092 ")
	if err != nil {
		t.Fatalf("parseKafkaServers returned an error: %v", err)
	}
	if want := []string{"kafka-a:9092", "kafka-b:9092"}; !reflect.DeepEqual(servers, want) {
		t.Fatalf("parseKafkaServers() = %v, want %v", servers, want)
	}
	for _, input := range []string{"", "a:9092,,b:9092", " , "} {
		if _, err := parseKafkaServers(input); err == nil {
			t.Errorf("parseKafkaServers(%q) accepted an empty address", input)
		}
	}
}

// TestValidateZooKeeperAddressTrimsAndRejectsEmpty 检查 ZooKeeper 地址标准化。
func TestValidateZooKeeperAddressTrimsAndRejectsEmpty(t *testing.T) {
	address, err := validateZooKeeperAddress(" zk-a:2181 ")
	if err != nil || address != "zk-a:2181" {
		t.Fatalf("validateZooKeeperAddress() = %q, %v", address, err)
	}
	if _, err := validateZooKeeperAddress("  "); err == nil {
		t.Fatal("validateZooKeeperAddress accepted a blank address")
	}
}

// TestWithAdminClosesAfterUseError 检查用例失败时也只关闭一次 Admin。
func TestWithAdminClosesAfterUseError(t *testing.T) {
	admin := &trackedAdmin{}
	wantErr := errors.New("operation failed")
	factory := func(context.Context, []string) (*trackedAdmin, error) { return admin, nil }
	err := withAdmin(context.Background(), factory, []string{"kafka:9092"}, "create admin", func(*trackedAdmin) error {
		return wantErr
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("withAdmin() error = %v, want wrapped %v", err, wantErr)
	}
	if admin.closeCalls != 1 {
		t.Fatalf("Close call count = %d, want 1", admin.closeCalls)
	}
}

// TestWithAdminReturnsCloseError 检查成功用例中的 Admin 关闭错误会返回。
func TestWithAdminReturnsCloseError(t *testing.T) {
	wantErr := errors.New("close failed")
	admin := &trackedAdmin{closeErr: wantErr}
	factory := func(context.Context, []string) (*trackedAdmin, error) { return admin, nil }
	err := withAdmin(context.Background(), factory, nil, "create admin", func(*trackedAdmin) error { return nil })
	if !errors.Is(err, wantErr) {
		t.Fatalf("withAdmin() error = %v, want wrapped %v", err, wantErr)
	}
	if admin.closeCalls != 1 {
		t.Fatalf("Close call count = %d, want 1", admin.closeCalls)
	}
}

// TestNestedAdminCreationFailureClosesOuterResource 检查第二个 Admin 创建失败时关闭第一个。
func TestNestedAdminCreationFailureClosesOuterResource(t *testing.T) {
	admin := &trackedAdmin{}
	wantErr := errors.New("topic admin creation failed")
	outerFactory := func(context.Context, []string) (*trackedAdmin, error) { return admin, nil }
	innerFactory := func(context.Context, []string) (*trackedAdmin, error) { return nil, wantErr }
	err := withAdmin(context.Background(), outerFactory, nil, "create broker admin", func(*trackedAdmin) error {
		return withAdmin(context.Background(), innerFactory, nil, "create topic admin", func(*trackedAdmin) error { return nil })
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("nested withAdmin() error = %v, want wrapped %v", err, wantErr)
	}
	if admin.closeCalls != 1 {
		t.Fatalf("outer Admin Close call count = %d, want 1", admin.closeCalls)
	}
}

// TestReassignmentInputErrorsAvoidAdminCreation 检查参数错误在连接 Kafka 前返回。
func TestReassignmentInputErrorsAvoidAdminCreation(t *testing.T) {
	adminCalls := 0
	topicAdminCalls := 0
	newAdmin := ports.BrokerAdminFactory(func(context.Context, []string) (ports.BrokerAdmin, error) {
		adminCalls++
		return nil, nil
	})
	newTopicAdmin := ports.TopicAdminFactory(func(context.Context, []string) (ports.TopicAdmin, error) {
		topicAdminCalls++
		return nil, nil
	})

	checks := []struct {
		name string
		run  func() error
	}{
		{
			name: "broker addition requires zookeeper",
			run: func() error {
				return RebalanceTopicReplicasAfterBrokerAdditionRun(context.Background(), newAdmin, newTopicAdmin, reassignmentTopicOutputStub{}, reassignmentSummaryOutputStub{}, nil, "kafka:9092", "orders", " ", false)
			},
		},
		{
			name: "broker removal validates ids first",
			run: func() error {
				return RepairTopicReplicasForBrokerRemovalRun(context.Background(), newAdmin, newTopicAdmin, reassignmentTopicOutputStub{}, reassignmentSummaryOutputStub{}, nil, "kafka:9092", "bad-id", "zk:2181", false)
			},
		},
		{
			name: "rf adjustment requires zookeeper",
			run: func() error {
				return AdjustTopicsRFRun(context.Background(), newAdmin, newTopicAdmin, reassignmentTopicOutputStub{}, reassignmentSummaryOutputStub{}, nil, "kafka:9092", " ", "orders", "rf:2", false)
			},
		},
		{
			name: "rf adjustment validates kafka addresses",
			run: func() error {
				return AdjustTopicsRFRun(context.Background(), newAdmin, newTopicAdmin, reassignmentTopicOutputStub{}, reassignmentSummaryOutputStub{}, nil, "kafka:9092,,kafka-b:9092", "zk:2181", "orders", "rf:2", false)
			},
		},
	}
	for _, check := range checks {
		t.Run(check.name, func(t *testing.T) {
			if err := check.run(); err == nil {
				t.Fatal("invalid input returned no error")
			}
		})
	}
	if adminCalls != 0 || topicAdminCalls != 0 {
		t.Fatalf("Admin factories called for invalid inputs: broker=%d topic=%d", adminCalls, topicAdminCalls)
	}
}
