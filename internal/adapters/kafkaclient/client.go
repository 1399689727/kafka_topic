// Package kafkaclient 集中校验连接地址并构造 Kafka 管理客户端。
package kafkaclient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/Shopify/sarama"
	"kafka_topic/internal/platform/retry"
)

// NewAdmin 创建使用统一超时和可选 TLS/SASL 环境配置的 ClusterAdmin。
func NewAdmin(ctx context.Context, servers []string) (sarama.ClusterAdmin, error) {
	cleaned := make([]string, 0, len(servers))
	for _, server := range servers {
		server = strings.TrimSpace(server)
		if server == "" {
			return nil, fmt.Errorf("Kafka server 地址不能为空")
		}
		cleaned = append(cleaned, server)
	}
	if len(cleaned) == 0 {
		return nil, fmt.Errorf("至少需要一个 Kafka server 地址")
	}
	config, err := configFromEnvironment()
	if err != nil {
		return nil, err
	}
	var admin sarama.ClusterAdmin
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	err = retry.Do(ctx, "连接 Kafka 管理接口", func() error {
		created, createErr := sarama.NewClusterAdmin(cleaned, config)
		if createErr != nil {
			return createErr
		}
		admin = created
		return nil
	})
	if err != nil {
		return nil, err
	}
	return admin, nil
}

// configFromEnvironment 根据可选环境变量生成 Sarama 超时、TLS 和 SASL 配置。
func configFromEnvironment() (*sarama.Config, error) {
	config := sarama.NewConfig()
	config.Net.DialTimeout = 10 * time.Second
	config.Net.ReadTimeout = 30 * time.Second
	config.Net.WriteTimeout = 30 * time.Second
	config.Admin.Timeout = 30 * time.Second

	tlsEnabled := strings.EqualFold(os.Getenv("KAFKA_TLS_ENABLED"), "true")
	caFile := os.Getenv("KAFKA_TLS_CA_FILE")
	certFile := os.Getenv("KAFKA_TLS_CERT_FILE")
	keyFile := os.Getenv("KAFKA_TLS_KEY_FILE")
	serverName := os.Getenv("KAFKA_TLS_SERVER_NAME")
	if tlsEnabled || caFile != "" || certFile != "" || keyFile != "" || serverName != "" {
		tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: serverName}
		if caFile != "" {
			caPEM, err := os.ReadFile(caFile)
			if err != nil {
				return nil, fmt.Errorf("读取 Kafka TLS CA 文件: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(caPEM) {
				return nil, fmt.Errorf("Kafka TLS CA 文件中没有可用证书")
			}
			tlsConfig.RootCAs = pool
		}
		if (certFile == "") != (keyFile == "") {
			return nil, fmt.Errorf("Kafka TLS 客户端证书和私钥必须同时配置")
		}
		if certFile != "" {
			certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
			if err != nil {
				return nil, fmt.Errorf("加载 Kafka TLS 客户端证书: %w", err)
			}
			tlsConfig.Certificates = []tls.Certificate{certificate}
		}
		config.Net.TLS.Enable = true
		config.Net.TLS.Config = tlsConfig
	}

	username := os.Getenv("KAFKA_SASL_USERNAME")
	password := os.Getenv("KAFKA_SASL_PASSWORD")
	mechanism := strings.ToUpper(strings.TrimSpace(os.Getenv("KAFKA_SASL_MECHANISM")))
	if username != "" || password != "" || mechanism != "" {
		if username == "" || password == "" {
			return nil, fmt.Errorf("Kafka SASL 用户名和密码必须同时配置")
		}
		if mechanism == "" {
			mechanism = "PLAIN"
		}
		if mechanism != "PLAIN" {
			return nil, fmt.Errorf("当前仅支持 Kafka SASL PLAIN 机制")
		}
		config.Net.SASL.Enable = true
		config.Net.SASL.User = username
		config.Net.SASL.Password = password
		config.Net.SASL.Mechanism = sarama.SASLTypePlaintext
	}
	return config, nil
}
