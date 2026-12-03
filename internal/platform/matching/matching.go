// Package matching 提供 topic 和 consumer group 共用的名称匹配逻辑。
package matching

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// Names 按逗号分隔的精确名称或 * 通配模式筛选候选项，并返回排序后的去重结果。
func Names(input string, candidates []string) ([]string, error) {
	parts := strings.Split(input, ",")
	if err := Validate(input); err != nil {
		return nil, err
	}
	selected := make(map[string]struct{})
	for _, raw := range parts {
		pattern := strings.TrimSpace(raw)
		if pattern == "" {
			return nil, fmt.Errorf("匹配项不能为空")
		}
		if !strings.Contains(pattern, "*") {
			for _, candidate := range candidates {
				if candidate == pattern {
					selected[candidate] = struct{}{}
					break
				}
			}
			continue
		}
		segments := strings.Split(pattern, "*")
		for i := range segments {
			segments[i] = regexp.QuoteMeta(segments[i])
		}
		matcher, err := regexp.Compile(strings.Join(segments, ".*"))
		if err != nil {
			return nil, fmt.Errorf("无效匹配模式 %q: %w", pattern, err)
		}
		for _, candidate := range candidates {
			if matcher.MatchString(candidate) {
				selected[candidate] = struct{}{}
			}
		}
	}
	result := make([]string, 0, len(selected))
	for candidate := range selected {
		result = append(result, candidate)
	}
	sort.Strings(result)
	return result, nil
}

// Validate 检查逗号分隔的名称或通配模式中不存在空项。
func Validate(input string) error {
	for _, raw := range strings.Split(input, ",") {
		if strings.TrimSpace(raw) == "" {
			return fmt.Errorf("匹配项不能为空")
		}
	}
	return nil
}
