// 本文件将 Sarama broker 查询适配为应用层端口。
package kafkaclient

import (
	"context"

	"github.com/Shopify/sarama"
	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/domain/topic"
)

// brokerClusterAdmin 声明 broker adapter 使用的最小 Sarama 能力。
type brokerClusterAdmin interface {
	DescribeCluster() ([]*sarama.Broker, int32, error)
	Close() error
}

// brokerAdminAdapter 使用 Sarama 查询 broker 并转换为领域模型。
type brokerAdminAdapter struct {
	admin brokerClusterAdmin
}

// NewBrokerAdmin 创建 broker 查询和 reassignment 用例使用的管理端口。
func NewBrokerAdmin(ctx context.Context, servers []string) (ports.BrokerAdmin, error) {
	admin, err := NewAdmin(ctx, servers)
	if err != nil {
		return nil, err
	}
	return &brokerAdminAdapter{admin: admin}, nil
}

// DescribeBrokers 查询集群 broker 元数据并转换为领域模型。
func (adapter *brokerAdminAdapter) DescribeBrokers() ([]topic.Broker, error) {
	brokers, _, err := adapter.admin.DescribeCluster()
	if err != nil {
		return nil, err
	}
	result := make([]topic.Broker, 0, len(brokers))
	for _, broker := range brokers {
		result = append(result, toTopicBroker(broker.ID(), broker.Rack(), broker.Addr()))
	}
	return result, nil
}

// toTopicBroker 将 Sarama broker 字段映射为领域模型。
func toTopicBroker(id int32, rack string, address string) topic.Broker {
	return topic.Broker{BrokerID: id, Rack: rack, Addr: address}
}

// Close 关闭底层 Sarama 管理客户端。
func (adapter *brokerAdminAdapter) Close() error {
	return adapter.admin.Close()
}

var _ ports.BrokerAdmin = (*brokerAdminAdapter)(nil)
