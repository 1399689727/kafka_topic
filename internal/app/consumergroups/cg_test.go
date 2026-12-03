// 本文件测试 consumer group 共享匹配逻辑的错误传播和结果选择。
package consumergroups

import "testing"

// TestFuzzySearchMatchesWildcard 检查 consumer group 支持星号通配匹配。
func TestFuzzySearchMatchesWildcard(t *testing.T) {
	got, err := FuzzySearch([]string{"worker-*"}, map[string]bool{"worker-a": true, "worker-b": true, "other": true})
	if err != nil {
		t.Fatalf("FuzzySearch returned an error: %v", err)
	}
	if len(got) != 2 || !got["worker-a"] || !got["worker-b"] {
		t.Fatalf("unexpected matches: %#v", got)
	}
}

// TestFuzzySearchRejectsEmptyPattern 检查空 group 匹配项不会静默通过。
func TestFuzzySearchRejectsEmptyPattern(t *testing.T) {
	if _, err := FuzzySearch([]string{"worker-", ""}, map[string]bool{"worker-a": true}); err == nil {
		t.Fatal("FuzzySearch accepted an empty pattern")
	}
}
