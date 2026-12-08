// 本文件测试 broker adapter 的元数据映射和错误传递。
package kafkaclient

import (
	"errors"
	"testing"

	"github.com/Shopify/sarama"
)

// fakeBrokerClusterAdmin 为 broker adapter 提供可控的查询结果。
type fakeBrokerClusterAdmin struct {
	err         error
	closeErr    error
	closeCalls  int
	brokerItems []*sarama.Broker
}

// DescribeCluster 返回测试设置的 broker 列表或错误。
func (admin *fakeBrokerClusterAdmin) DescribeCluster() ([]*sarama.Broker, int32, error) {
	return admin.brokerItems, 0, admin.err
}

// Close 记录关闭调用并返回测试设置的错误。
func (admin *fakeBrokerClusterAdmin) Close() error {
	admin.closeCalls++
	return admin.closeErr
}

// TestToTopicBrokerMapsFields 检查 broker 元数据完整映射到领域模型。
func TestToTopicBrokerMapsFields(t *testing.T) {
	got := toTopicBroker(7, "rack-a", "broker-a:9092")
	if got.BrokerID != 7 || got.Rack != "rack-a" || got.Addr != "broker-a:9092" {
		t.Fatalf("toTopicBroker() = %#v", got)
	}
}

// TestBrokerAdminAdapterReturnsDescribeError 检查 broker 查询错误原样传递。
func TestBrokerAdminAdapterReturnsDescribeError(t *testing.T) {
	wantErr := errors.New("describe failed")
	adapter := &brokerAdminAdapter{admin: &fakeBrokerClusterAdmin{err: wantErr}}
	if _, err := adapter.DescribeBrokers(); !errors.Is(err, wantErr) {
		t.Fatalf("DescribeBrokers() error = %v, want %v", err, wantErr)
	}
}

// TestBrokerAdminAdapterClosesUnderlyingAdmin 检查关闭操作委托给 Sarama 客户端。
func TestBrokerAdminAdapterClosesUnderlyingAdmin(t *testing.T) {
	underlying := &fakeBrokerClusterAdmin{}
	adapter := &brokerAdminAdapter{admin: underlying}
	if err := adapter.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if underlying.closeCalls != 1 {
		t.Fatalf("underlying Close call count = %d, want 1", underlying.closeCalls)
	}
}
