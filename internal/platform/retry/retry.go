// Package retry 提供符合仓库约定的远程操作单次重试策略。
package retry

import (
	"context"
	"fmt"
	"time"
)

// Delay 是首次失败后等待的固定间隔。
const Delay = 3 * time.Second

// Do 首次失败后等待三秒并重试一次，第二次失败时返回带操作上下文的错误。
func Do(ctx context.Context, operation string, call func() error) error {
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
	timer := time.NewTimer(Delay)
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
