// Package consumergroups 查询 Kafka consumer group 的状态和成员信息。
package consumergroups

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/platform/matching"
	"kafka_topic/internal/platform/retry"
)

// DescConGroups 查询匹配 consumer group 的状态，并通过输出端口展示结果。
func DescConGroups(ctx context.Context, newAdmin ports.ConsumerGroupAdminFactory, output ports.ConsumerGroupOutput, inServers string, inGroup string, isDetail bool) (err error) {
	if newAdmin == nil {
		return errors.New("consumer group Admin 工厂未配置")
	}
	if err := matching.Validate(inGroup); err != nil {
		return err
	}
	if output == nil {
		return errors.New("consumer group 输出端口未配置")
	}
	servers, err := parseServers(inServers)
	if err != nil {
		return err
	}
	admin, err := newAdmin(ctx, servers)
	if err != nil {
		return fmt.Errorf("create Kafka admin client: %w", err)
	}
	if admin == nil {
		return errors.New("consumer group Admin 工厂返回空客户端")
	}
	defer func() {
		if closeErr := admin.Close(); closeErr != nil {
			if err == nil {
				err = fmt.Errorf("关闭 consumer group Admin: %w", closeErr)
			} else {
				err = fmt.Errorf("%w; 关闭 consumer group Admin 失败: %v", err, closeErr)
			}
		}
	}()

	var allGroups map[string]string
	err = retry.DoReadOnly(ctx, "列出 consumer groups", func() error {
		var callErr error
		allGroups, callErr = admin.ListConsumerGroups()
		return callErr
	})
	if err != nil {
		return fmt.Errorf("list consumer groups: %w", err)
	}
	groupNames := make([]string, 0, len(allGroups))
	for name := range allGroups {
		groupNames = append(groupNames, name)
	}
	selected, err := selectGroupNames(inGroup, groupNames)
	if err != nil {
		return err
	}
	sort.Strings(selected)
	if len(selected) == 0 {
		return nil
	}

	var descriptions []ports.ConsumerGroupInfo
	err = retry.DoReadOnly(ctx, "查询 consumer group 详情", func() error {
		var callErr error
		descriptions, callErr = admin.DescribeConsumerGroups(selected)
		return callErr
	})
	if err != nil {
		return fmt.Errorf("describe consumer groups: %w", err)
	}
	descriptionByID := make(map[string]ports.ConsumerGroupInfo, len(descriptions))
	for _, description := range descriptions {
		descriptionByID[description.GroupID] = description
	}
	orderedDescriptions := make([]ports.ConsumerGroupInfo, 0, len(selected))
	for _, groupID := range selected {
		description, ok := descriptionByID[groupID]
		if !ok {
			return fmt.Errorf("consumer group %q was not returned by describe", groupID)
		}
		orderedDescriptions = append(orderedDescriptions, description)
	}
	return output.PrintConsumerGroups(orderedDescriptions, isDetail)
}

// selectGroupNames 按精确名称或星号通配符筛选 consumer group。
func selectGroupNames(selector string, candidates []string) ([]string, error) {
	return matching.Names(selector, candidates)
}

// parseServers 清理并校验逗号分隔的 Kafka bootstrap server 地址。
func parseServers(input string) ([]string, error) {
	parts := strings.Split(input, ",")
	servers := make([]string, 0, len(parts))
	for _, part := range parts {
		server := strings.TrimSpace(part)
		if server == "" {
			return nil, errors.New("Kafka server 地址不能为空")
		}
		servers = append(servers, server)
	}
	return servers, nil
}
