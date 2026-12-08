// 本文件测试 consumer group 输出 adapter 的 JSON 字段与排序。
package consumeroutput

import (
	"io"
	"os"
	"strings"
	"testing"

	"kafka_topic/internal/app/ports"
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

// TestPrintConsumerGroupsKeepsJSONNamesAndSortOrder 检查 group JSON 字段与成员顺序。
func TestPrintConsumerGroupsKeepsJSONNamesAndSortOrder(t *testing.T) {
	content, err := captureStdout(t, func() error {
		return (Stdout{}).PrintConsumerGroups([]ports.ConsumerGroupInfo{
			{GroupID: "zeta", State: "Stable", Members: []ports.ConsumerGroupMember{{MemberID: "z", ClientID: "client-z"}, {MemberID: "a", ClientID: "client-a"}}},
			{GroupID: "alpha", State: "Stable"},
		}, true)
	})
	if err != nil {
		t.Fatalf("PrintConsumerGroups() error = %v", err)
	}
	alpha := strings.Index(content, `"GroupId":"alpha"`)
	zeta := strings.Index(content, `"GroupId":"zeta"`)
	memberA := strings.Index(content, `"ClientId":"client-a"`)
	memberZ := strings.Index(content, `"ClientId":"client-z"`)
	if alpha < 0 || zeta < 0 || alpha > zeta || memberA < 0 || memberZ < 0 || memberA > memberZ {
		t.Fatalf("consumer group JSON missing or out of order: %s", content)
	}
}
