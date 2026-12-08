// 本文件测试 topic 和 broker 输出 adapter 的 JSON 格式与稳定顺序。
package topicoutput

import (
	"io"
	"os"
	"strings"
	"testing"

	"kafka_topic/internal/domain/topic"
)

// captureStdout 捕获一次输出调用写入标准输出的内容。
func captureStdout(t *testing.T, run func() error) (string, error) {
	t.Helper()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("创建输出管道: %v", err)
	}
	previous := os.Stdout
	os.Stdout = writer
	callErr := run()
	if err := writer.Close(); err != nil {
		t.Fatalf("关闭输出管道: %v", err)
	}
	os.Stdout = previous
	content, readErr := io.ReadAll(reader)
	if err := reader.Close(); err != nil {
		t.Fatalf("关闭输入管道: %v", err)
	}
	if readErr != nil {
		t.Fatalf("读取捕获输出: %v", readErr)
	}
	return string(content), callErr
}

// TestPrintTopicsKeepsJSONNamesAndSortOrder 检查 topic 输出字段与名称顺序。
func TestPrintTopicsKeepsJSONNamesAndSortOrder(t *testing.T) {
	content, err := captureStdout(t, func() error {
		return (Stdout{}).PrintTopics(map[string]*topic.Topic{
			"zeta":  {ShortTopic: topic.ShortTopic{TopicName: "zeta"}},
			"alpha": {ShortTopic: topic.ShortTopic{TopicName: "alpha"}},
		}, false)
	})
	if err != nil {
		t.Fatalf("PrintTopics() error = %v", err)
	}
	if strings.Index(content, `"TopicName":"alpha"`) < 0 || strings.Index(content, `"TopicName":"alpha"`) > strings.Index(content, `"TopicName":"zeta"`) {
		t.Fatalf("topic JSON missing or out of order: %s", content)
	}
}

// TestPrintBrokersSortsAndPrintsJSON 检查 broker 输出排序和兼容 JSON 字段。
func TestPrintBrokersSortsAndPrintsJSON(t *testing.T) {
	content, err := captureStdout(t, func() error {
		return (Stdout{}).PrintBrokers([]topic.Broker{
			{BrokerID: 9, Addr: "b:9092"},
			{BrokerID: 2, Addr: "a:9092"},
		})
	})
	if err != nil {
		t.Fatalf("PrintBrokers() error = %v", err)
	}
	if strings.Index(content, `"BrokerID":2`) < 0 || strings.Index(content, `"BrokerID":2`) > strings.Index(content, `"BrokerID":9`) {
		t.Fatalf("broker JSON missing or out of order: %s", content)
	}
}

// TestPrintReassignmentSummaryPrintsPlanFields 检查 reassignment 摘要展示目标和 topic。
func TestPrintReassignmentSummaryPrintsPlanFields(t *testing.T) {
	content, err := captureStdout(t, func() error {
		return (Stdout{}).PrintReassignmentSummary("1,2", []string{"orders"})
	})
	if err != nil {
		t.Fatalf("PrintReassignmentSummary() error = %v", err)
	}
	if !strings.Contains(content, "AvailableBrokers: 1,2") || !strings.Contains(content, "orders") {
		t.Fatalf("summary output = %q", content)
	}
}
