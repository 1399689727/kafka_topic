// 本文件测试共享名称匹配器的精确匹配、通配和输入校验。
package matching

import (
	"reflect"
	"testing"
)

// TestNamesExactAndWildcard 检查通配匹配会排序并去重。
func TestNamesExactAndWildcard(t *testing.T) {
	got, err := Names("orders.*", []string{"orders.v2", "orders.v1", "payments", "orders.v1"})
	if err != nil {
		t.Fatalf("Names returned an error: %v", err)
	}
	want := []string{"orders.v1", "orders.v2"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Names() = %#v, want %#v", got, want)
	}
}

// TestNamesQuotesRegexpMetacharacters 检查星号以外的正则字符按字面匹配。
func TestNamesQuotesRegexpMetacharacters(t *testing.T) {
	got, err := Names("orders.v*", []string{"orders.v1", "ordersxv1", "orders.v2"})
	if err != nil {
		t.Fatalf("Names returned an error: %v", err)
	}
	want := []string{"orders.v1", "orders.v2"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Names() = %#v, want %#v", got, want)
	}
}

// TestNamesRejectsEmptyPattern 检查空匹配段会返回错误。
func TestNamesRejectsEmptyPattern(t *testing.T) {
	if _, err := Names("orders,,payments", []string{"orders", "payments"}); err == nil {
		t.Fatal("Names() accepted an empty pattern")
	}
}
