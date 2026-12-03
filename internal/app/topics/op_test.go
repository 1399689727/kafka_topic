// 本文件测试 topic 名称解析与批量错误汇总。
package topics

import (
	"reflect"
	"testing"
)

// TestParseExactNamesTrimsDeduplicatesAndSorts 检查精确 topic 名称标准化。
func TestParseExactNamesTrimsDeduplicatesAndSorts(t *testing.T) {
	got, err := parseExactNames(" zeta,alpha,zeta ")
	if err != nil {
		t.Fatalf("parseExactNames returned an error: %v", err)
	}
	want := []string{"alpha", "zeta"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("parseExactNames() = %v, want %v", got, want)
	}
}

// TestParseExactNamesRejectsWildcardAndEmptyParts 检查变更命令拒绝通配和空项。
func TestParseExactNamesRejectsWildcardAndEmptyParts(t *testing.T) {
	for _, input := range []string{"orders,*", "orders,,payments", "  "} {
		if _, err := parseExactNames(input); err == nil {
			t.Errorf("parseExactNames(%q) accepted invalid input", input)
		}
	}
}

// TestBatchErrorReportsEveryFailure 检查批量错误包含全部失败项。
func TestBatchErrorReportsEveryFailure(t *testing.T) {
	err := batchError("创建 topic", []string{"orders: timeout", "payments: denied"})
	if err == nil || err.Error() != "创建 topic失败: orders: timeout; payments: denied" {
		t.Fatalf("batchError() = %v", err)
	}
}
