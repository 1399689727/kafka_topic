// 本文件测试只读远程重试策略对临时错误和确定性错误的处理。
package retry

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

// temporaryTestError 表示测试中的可重试网络超时。
type temporaryTestError struct{}

// Error 返回测试超时错误文本。
func (temporaryTestError) Error() string { return "temporary timeout" }

// Timeout 表示测试错误属于超时。
func (temporaryTestError) Timeout() bool { return true }

// Temporary 表示测试错误可以通过重试恢复。
func (temporaryTestError) Temporary() bool { return true }

var _ net.Error = temporaryTestError{}

// TestDoReadOnlyRetriesTemporaryErrorOnce 检查临时网络错误只触发一次重试。
func TestDoReadOnlyRetriesTemporaryErrorOnce(t *testing.T) {
	calls := 0
	err := doReadOnly(context.Background(), "查询", func() error {
		calls++
		if calls == 1 {
			return temporaryTestError{}
		}
		return nil
	}, 0)
	if err != nil {
		t.Fatalf("doReadOnly returned an error: %v", err)
	}
	if calls != 2 {
		t.Fatalf("call count = %d, want 2", calls)
	}
}

// TestDoReadOnlyDoesNotRetryPermanentError 检查确定性错误不会重试。
func TestDoReadOnlyDoesNotRetryPermanentError(t *testing.T) {
	calls := 0
	wantErr := errors.New("permission denied")
	err := doReadOnly(context.Background(), "查询", func() error {
		calls++
		return wantErr
	}, 0)
	if !errors.Is(err, wantErr) {
		t.Fatalf("doReadOnly error = %v, want wrapped %v", err, wantErr)
	}
	if calls != 1 {
		t.Fatalf("call count = %d, want 1", calls)
	}
}

// TestDoReadOnlyHonorsCancellation 检查等待重试期间取消上下文后不会再次调用。
func TestDoReadOnlyHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	err := doReadOnly(ctx, "查询", func() error {
		calls++
		cancel()
		return temporaryTestError{}
	}, time.Hour)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("doReadOnly error = %v, want context.Canceled", err)
	}
	if calls != 1 {
		t.Fatalf("call count = %d, want 1", calls)
	}
}
