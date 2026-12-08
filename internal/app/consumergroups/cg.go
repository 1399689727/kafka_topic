// Package consumergroups 查询 Kafka consumer group 的状态和成员信息。
package consumergroups

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/Shopify/sarama"
	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/platform/matching"
	"kafka_topic/internal/platform/prettyjson"
	"kafka_topic/internal/platform/retry"
)

// groupMemberDescription 保存 consumer group 成员的客户端标识和主机地址；导出字段用于保持 JSON 输出。
type groupMemberDescription struct {
	ClientID   string `json:"ClientId"`
	ClientHost string `json:"ClientHost"`
}

// groupDescriptionShort 保存 consumer group 的概要信息；导出字段用于保持 JSON 输出。
type groupDescriptionShort struct {
	GroupID string `json:"GroupId"`
	State   string `json:"State"`
}

// groupDescription 保存 consumer group 的概要和成员信息；导出字段用于保持 JSON 输出。
type groupDescription struct {
	GroupID string                             `json:"GroupId"`
	State   string                             `json:"State"`
	Members map[string]*groupMemberDescription `json:"Members"`
}

// FuzzySearch 按精确名称或星号通配符筛选 consumer group。
func FuzzySearch(inGroup []string, allGroups map[string]bool) (map[string]bool, error) {
	candidates := make([]string, 0, len(allGroups))
	for name := range allGroups {
		candidates = append(candidates, name)
	}
	names, err := matching.Names(strings.Join(inGroup, ","), candidates)
	if err != nil {
		return nil, err
	}
	result := make(map[string]bool, len(names))
	for _, name := range names {
		result[name] = true
	}
	return result, nil
}

// DescConGroups 查询匹配 consumer group 的状态；详情模式还会输出成员客户端信息。
func DescConGroups(ctx context.Context, newAdmin ports.AdminFactory, inServers string, inGroup string, isDetail bool) error {
	if err := matching.Validate(inGroup); err != nil {
		return err
	}
	servers, err := parseServers(inServers)
	if err != nil {
		return err
	}
	admin, err := newAdmin(ctx, servers)
	if err != nil {
		return fmt.Errorf("create Kafka admin client: %w", err)
	}
	defer admin.Close()

	var allGroups map[string]string
	err = retry.Do(ctx, "列出 consumer groups", func() error {
		var callErr error
		allGroups, callErr = admin.ListConsumerGroups()
		return callErr
	})
	if err != nil {
		return fmt.Errorf("list consumer groups: %w", err)
	}
	groupNames := make(map[string]bool, len(allGroups))
	for name := range allGroups {
		groupNames[name] = true
	}
	wanted, err := FuzzySearch(strings.Split(inGroup, ","), groupNames)
	if err != nil {
		return err
	}
	selected := make([]string, 0, len(wanted))
	for name := range wanted {
		selected = append(selected, name)
	}
	sort.Strings(selected)
	if len(selected) == 0 {
		return nil
	}

	var descriptions []*sarama.GroupDescription
	err = retry.Do(ctx, "查询 consumer group 详情", func() error {
		var callErr error
		descriptions, callErr = admin.DescribeConsumerGroups(selected)
		return callErr
	})
	if err != nil {
		return fmt.Errorf("describe consumer groups: %w", err)
	}
	shortByID := make(map[string]*groupDescriptionShort, len(descriptions))
	detailByID := make(map[string]*groupDescription, len(descriptions))
	for _, description := range descriptions {
		shortByID[description.GroupId] = &groupDescriptionShort{
			GroupID: description.GroupId,
			State:   description.State,
		}
		members := make(map[string]*groupMemberDescription, len(description.Members))
		for memberID, member := range description.Members {
			members[memberID] = &groupMemberDescription{
				ClientID:   member.ClientId,
				ClientHost: strings.TrimPrefix(member.ClientHost, "/"),
			}
		}
		detailByID[description.GroupId] = &groupDescription{
			GroupID: description.GroupId,
			State:   description.State,
			Members: members,
		}
	}

	formatter := prettyjson.NewFormatter()
	formatter.Indent = 0
	formatter.Newline = ""
	for _, groupID := range selected {
		short, ok := shortByID[groupID]
		if !ok {
			return fmt.Errorf("consumer group %q was not returned by describe", groupID)
		}
		encoded, err := formatter.Marshal(short)
		if err != nil {
			return fmt.Errorf("format consumer group %q: %w", groupID, err)
		}
		fmt.Println(string(encoded))
		if !isDetail {
			continue
		}
		memberIDs := make([]string, 0, len(detailByID[groupID].Members))
		for memberID := range detailByID[groupID].Members {
			memberIDs = append(memberIDs, memberID)
		}
		sort.Strings(memberIDs)
		for _, memberID := range memberIDs {
			encoded, err = formatter.Marshal(detailByID[groupID].Members[memberID])
			if err != nil {
				return fmt.Errorf("format member %q in consumer group %q: %w", memberID, groupID, err)
			}
			fmt.Println(string(encoded))
		}
	}
	return nil
}

// parseServers 清理并校验逗号分隔的 Kafka bootstrap server 地址。
func parseServers(input string) ([]string, error) {
	parts := strings.Split(input, ",")
	servers := make([]string, 0, len(parts))
	for _, part := range parts {
		server := strings.TrimSpace(part)
		if server == "" {
			return nil, fmt.Errorf("Kafka server 地址不能为空")
		}
		servers = append(servers, server)
	}
	return servers, nil
}
