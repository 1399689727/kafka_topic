// 本文件通过标准输出展示 consumer group 状态和成员信息。
package consumeroutput

import (
	"fmt"
	"sort"

	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/platform/prettyjson"
)

// Stdout 将 consumer group 查询结果写入标准输出。
type Stdout struct{}

// consumerGroupSummary 保存保持兼容的 consumer group JSON 概要字段。
type consumerGroupSummary struct {
	GroupID string `json:"GroupId"` // Consumer group 的标识。
	State   string `json:"State"`   // Consumer group 当前状态。
}

// consumerGroupMember 保存保持兼容的成员 JSON 展示字段。
type consumerGroupMember struct {
	ClientID   string `json:"ClientId"`   // 成员连接使用的客户端标识。
	ClientHost string `json:"ClientHost"` // 成员连接的主机地址。
}

// PrintConsumerGroups 按 group 和 member ID 排序输出概要及可选成员详情。
func (Stdout) PrintConsumerGroups(groups []ports.ConsumerGroupInfo, detail bool) error {
	formatter := prettyjson.NewFormatter()
	formatter.Indent = 0
	formatter.Newline = ""
	sort.Slice(groups, func(i, j int) bool { return groups[i].GroupID < groups[j].GroupID })
	for _, group := range groups {
		encoded, err := formatter.Marshal(consumerGroupSummary{GroupID: group.GroupID, State: group.State})
		if err != nil {
			return fmt.Errorf("format consumer group %q: %w", group.GroupID, err)
		}
		fmt.Println(string(encoded))
		if !detail {
			continue
		}
		sort.Slice(group.Members, func(i, j int) bool { return group.Members[i].MemberID < group.Members[j].MemberID })
		for _, member := range group.Members {
			encoded, err = formatter.Marshal(consumerGroupMember{ClientID: member.ClientID, ClientHost: member.ClientHost})
			if err != nil {
				return fmt.Errorf("format member %q in consumer group %q: %w", member.MemberID, group.GroupID, err)
			}
			fmt.Println(string(encoded))
		}
	}
	return nil
}
