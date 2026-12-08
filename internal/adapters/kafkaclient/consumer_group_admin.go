// 本文件将 Sarama consumer group 查询适配为应用层端口。
package kafkaclient

import (
	"context"
	"fmt"
	"strings"

	"github.com/Shopify/sarama"
	"kafka_topic/internal/app/ports"
)

// consumerGroupAdminAdapter 使用 Sarama 实现 consumer group 管理端口。
type consumerGroupAdminAdapter struct {
	admin sarama.ClusterAdmin
}

// NewConsumerGroupAdmin 创建 consumer group 用例使用的管理端口。
func NewConsumerGroupAdmin(ctx context.Context, servers []string) (ports.ConsumerGroupAdmin, error) {
	admin, err := NewAdmin(ctx, servers)
	if err != nil {
		return nil, err
	}
	return &consumerGroupAdminAdapter{admin: admin}, nil
}

// ListConsumerGroups 查询集群中的 consumer group 名称及协议类型。
func (a *consumerGroupAdminAdapter) ListConsumerGroups() (map[string]string, error) {
	return a.admin.ListConsumerGroups()
}

// DescribeConsumerGroups 查询指定 group 并转换为应用层数据结构。
func (a *consumerGroupAdminAdapter) DescribeConsumerGroups(groupIDs []string) ([]ports.ConsumerGroupInfo, error) {
	descriptions, err := a.admin.DescribeConsumerGroups(groupIDs)
	if err != nil {
		return nil, err
	}
	groups := make([]ports.ConsumerGroupInfo, 0, len(descriptions))
	for _, description := range descriptions {
		if description == nil {
			return nil, fmt.Errorf("consumer group 描述结果为空")
		}
		if description.Err != sarama.ErrNoError {
			return nil, fmt.Errorf("describe consumer group %q: %w", description.GroupId, description.Err)
		}
		group := ports.ConsumerGroupInfo{
			GroupID: description.GroupId,
			State:   description.State,
			Members: make([]ports.ConsumerGroupMember, 0, len(description.Members)),
		}
		for memberID, member := range description.Members {
			if member == nil {
				return nil, fmt.Errorf("consumer group %q member %q 描述结果为空", description.GroupId, memberID)
			}
			group.Members = append(group.Members, ports.ConsumerGroupMember{
				MemberID:   memberID,
				ClientID:   member.ClientId,
				ClientHost: strings.TrimPrefix(member.ClientHost, "/"),
			})
		}
		groups = append(groups, group)
	}
	return groups, nil
}

// Close 关闭底层 Sarama 管理客户端。
func (a *consumerGroupAdminAdapter) Close() error {
	return a.admin.Close()
}
