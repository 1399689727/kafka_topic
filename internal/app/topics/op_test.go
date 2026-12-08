// 本文件测试 topic 名称解析与批量错误汇总。
package topics

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/domain/topic"
)

// failingWriteAdmin 记录 topic 写操作调用次数并返回模拟错误。
type failingWriteAdmin struct {
	deleteCalls    int
	createCalls    int
	partitionCalls int
	configCalls    int
}

// ListTopics 返回空列表，供 fake 满足管理端口。
func (*failingWriteAdmin) ListTopics() (map[string]*topic.Topic, error) { return nil, nil }

// DeleteTopic 记录一次删除并模拟远程错误。
func (a *failingWriteAdmin) DeleteTopic(string) error {
	a.deleteCalls++
	return errors.New("network timeout")
}

// CreateTopic 记录一次创建并模拟远程错误。
func (a *failingWriteAdmin) CreateTopic(string, int32, int16) error {
	a.createCalls++
	return errors.New("network timeout")
}

// CreatePartitions 记录一次扩分区并模拟远程错误。
func (a *failingWriteAdmin) CreatePartitions(string, int32) error {
	a.partitionCalls++
	return errors.New("network timeout")
}

// AlterTopicConfig 记录一次配置修改并模拟远程错误。
func (a *failingWriteAdmin) AlterTopicConfig(string, string, string) error {
	a.configCalls++
	return errors.New("network timeout")
}

// Close 供 fake 管理端口满足资源接口。
func (*failingWriteAdmin) Close() error { return nil }

var _ ports.TopicAdmin = (*failingWriteAdmin)(nil)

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

// TestTopicWriteOperationsAreNotRetried 检查 topic 写操作失败后只调用一次。
func TestTopicWriteOperationsAreNotRetried(t *testing.T) {
	admin := &failingWriteAdmin{}
	ctx := context.Background()
	topicInfo := &topic.Topic{ShortTopic: topic.ShortTopic{NumPartitions: 1}}

	checks := []struct {
		name  string
		run   func() error
		count func() int
	}{
		{
			name: "delete",
			run: func() error {
				return (&dropTopics{OpTopics: OpTopics{Topics: Topics{ExistTP: map[string]*topic.Topic{"orders": topicInfo}}, admin: admin}}).operate(ctx)
			},
			count: func() int { return admin.deleteCalls },
		},
		{
			name: "create",
			run: func() error {
				return (&createTopics{OpTopics: OpTopics{Topics: Topics{NotExistTP: []string{"orders"}}, admin: admin}, createNumPartitions: 1, createReplicaFactor: 1}).operate(ctx)
			},
			count: func() int { return admin.createCalls },
		},
		{
			name: "increase partitions",
			run: func() error {
				return (&modifyTopics{OpTopics: OpTopics{Topics: Topics{ExistTP: map[string]*topic.Topic{"orders": topicInfo}}, admin: admin}, attrKey: "partition", attrVal: "2"}).operate(ctx)
			},
			count: func() int { return admin.partitionCalls },
		},
		{
			name: "alter config",
			run: func() error {
				return (&modifyTopics{OpTopics: OpTopics{Topics: Topics{ExistTP: map[string]*topic.Topic{"orders": topicInfo}}, admin: admin}, attrKey: "retention_ms", attrVal: "1000"}).operate(ctx)
			},
			count: func() int { return admin.configCalls },
		},
	}
	for _, check := range checks {
		t.Run(check.name, func(t *testing.T) {
			if err := check.run(); err == nil {
				t.Fatal("write operation returned no error")
			}
			if got := check.count(); got != 1 {
				t.Fatalf("call count = %d, want 1", got)
			}
		})
	}
}
