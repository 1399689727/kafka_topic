// 本文件测试 consumer group 共享匹配逻辑的错误传播和结果选择。
package consumergroups

import (
	"context"
	"errors"
	"testing"

	"kafka_topic/internal/app/ports"
)

// closeErrorConsumerAdmin 为关闭错误测试提供最小 consumer group 管理端口。
type closeErrorConsumerAdmin struct {
	closeErr   error
	closeCalls int
}

// ListConsumerGroups 返回一个测试 group。
func (*closeErrorConsumerAdmin) ListConsumerGroups() (map[string]string, error) {
	return map[string]string{"group-a": "consumer"}, nil
}

// DescribeConsumerGroups 返回测试 group 详情。
func (*closeErrorConsumerAdmin) DescribeConsumerGroups(ids []string) ([]ports.ConsumerGroupInfo, error) {
	return []ports.ConsumerGroupInfo{{GroupID: ids[0], State: "Stable"}}, nil
}

// Close 记录关闭次数并返回配置的错误。
func (admin *closeErrorConsumerAdmin) Close() error {
	admin.closeCalls++
	return admin.closeErr
}

// closeErrorConsumerOutput 接收测试输出而不写终端。
type closeErrorConsumerOutput struct{}

// PrintConsumerGroups 在关闭错误测试中不产生输出。
func (closeErrorConsumerOutput) PrintConsumerGroups([]ports.ConsumerGroupInfo, bool) error {
	return nil
}

// TestFuzzySearchMatchesWildcard 检查 consumer group 支持星号通配匹配。
func TestFuzzySearchMatchesWildcard(t *testing.T) {
	got, err := selectGroupNames("worker-*", []string{"worker-a", "worker-b", "other"})
	if err != nil {
		t.Fatalf("FuzzySearch returned an error: %v", err)
	}
	if len(got) != 2 || got[0] != "worker-a" || got[1] != "worker-b" {
		t.Fatalf("unexpected matches: %#v", got)
	}
}

// TestFuzzySearchRejectsEmptyPattern 检查空 group 匹配项不会静默通过。
func TestFuzzySearchRejectsEmptyPattern(t *testing.T) {
	if _, err := selectGroupNames("worker-,", []string{"worker-a"}); err == nil {
		t.Fatal("FuzzySearch accepted an empty pattern")
	}
}

// TestDescConGroupsReturnsCloseError 检查 consumer group Admin 关闭失败会传递给调用方。
func TestDescConGroupsReturnsCloseError(t *testing.T) {
	wantErr := errors.New("close failed")
	admin := &closeErrorConsumerAdmin{closeErr: wantErr}
	factory := func(context.Context, []string) (ports.ConsumerGroupAdmin, error) { return admin, nil }
	err := DescConGroups(context.Background(), factory, closeErrorConsumerOutput{}, "broker:9092", "group-a", false)
	if !errors.Is(err, wantErr) {
		t.Fatalf("DescConGroups() error = %v, want wrapped close error", err)
	}
	if admin.closeCalls != 1 {
		t.Fatalf("Close call count = %d, want 1", admin.closeCalls)
	}
}
