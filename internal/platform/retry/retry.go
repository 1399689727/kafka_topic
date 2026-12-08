// Package retry 为可安全重复的只读远程操作提供单次重试策略。
package retry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"time"
)

// Delay 是首次失败后等待的固定间隔。
const Delay = 3 * time.Second

// DoReadOnly 对只读远程操作的临时故障等待三秒重试一次。
func DoReadOnly(ctx context.Context, operation string, call func() error) error {
	return doReadOnly(ctx, operation, call, Delay)
}

// doReadOnly 执行可注入等待时间的只读重试，供单元测试验证调用次数。
func doReadOnly(ctx context.Context, operation string, call func() error, delay time.Duration) error {
	if ctx == nil {
		return fmt.Errorf("%s: 上下文未提供", operation)
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%s: %w", operation, err)
	}
	if call == nil {
		return fmt.Errorf("%s: 远程操作未提供", operation)
	}
	firstErr := call()
	if firstErr == nil {
		return nil
	}
	if !isTemporaryRemoteError(firstErr) {
		return fmt.Errorf("%s: %w", operation, firstErr)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return fmt.Errorf("%s: 等待重试时上下文结束: %w", operation, ctx.Err())
	case <-timer.C:
	}
	if err := call(); err != nil {
		return fmt.Errorf("%s: 首次失败: %v；重试后失败: %w", operation, firstErr, err)
	}
	return nil
}

// isTemporaryRemoteError 识别可通过重试恢复的网络中断和超时错误。
func isTemporaryRemoteError(err error) bool {
	var networkErr net.Error
	if errors.As(err, &networkErr) && (networkErr.Timeout() || networkErr.Temporary()) {
		return true
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ETIMEDOUT) || errors.Is(err, syscall.EHOSTUNREACH) ||
		errors.Is(err, syscall.ENETUNREACH)
}
