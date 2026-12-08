// 本文件集中处理 reassignment 入口共享的参数校验与 Kafka Admin 生命周期。
package reassignment

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// adminCloser 描述由 reassignment 用例创建并负责关闭的 Kafka 管理资源。
type adminCloser interface {
	Close() error
}

// parseKafkaServers 解析并校验 Kafka bootstrap server 列表。
func parseKafkaServers(input string) ([]string, error) {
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

// validateZooKeeperAddress 清理并校验 reassignment 脚本使用的 ZooKeeper 地址。
func validateZooKeeperAddress(input string) (string, error) {
	address := strings.TrimSpace(input)
	if address == "" {
		return "", errors.New("zookeeper server 地址不能为空")
	}
	return address, nil
}

// withAdmin 创建 Kafka Admin，运行用例后统一关闭资源并传递关闭错误。
func withAdmin[T adminCloser](ctx context.Context, factory func(context.Context, []string) (T, error), servers []string, operation string, run func(T) error) (err error) {
	if ctx == nil {
		return errors.New("Kafka Admin 操作上下文不能为空")
	}
	if factory == nil {
		return errors.New("Kafka Admin 工厂未配置")
	}
	if run == nil {
		return errors.New("Kafka Admin 操作用例未配置")
	}
	admin, err := factory(ctx, servers)
	if err != nil {
		return fmt.Errorf("%s: %w", operation, err)
	}
	defer func() {
		if closeErr := admin.Close(); closeErr != nil {
			if err == nil {
				err = fmt.Errorf("关闭 Kafka Admin: %w", closeErr)
			} else {
				err = fmt.Errorf("%w; 关闭 Kafka Admin: %v", err, closeErr)
			}
		}
	}()
	return run(admin)
}
