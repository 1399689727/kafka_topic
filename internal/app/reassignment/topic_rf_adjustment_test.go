// 本文件测试 RF 调整计划的稳定选择和边界校验。
package reassignment

import (
	"reflect"
	"testing"

	"kafka_topic/internal/domain/topic"
)

// TestRFExpansionIsDeterministic 检查扩容按 broker ID 排序并稳定分配 log_dirs。
func TestRFExpansionIsDeterministic(t *testing.T) {
	rf := &topicRFPlan{
		topicReassignment: topicReassignment{
			currentPlan: reassignmentPlan{Version: 1, Partitions: []partitionAssignment{{
				Topic: "orders", Partition: 0, Replica: []int32{2, 1}, LogDirs: []string{"d1", "d2"},
			}}},
			brokers: map[int32]*topic.Broker{4: {}, 3: {}, 2: {}, 1: {}},
		},
		newRF: 3,
	}
	if err := rf.buildTargetPlan(); err != nil {
		t.Fatalf("buildTargetPlan returned an error: %v", err)
	}
	partition := rf.targetPlan.Partitions[0]
	if !reflect.DeepEqual(partition.Replica, []int32{2, 1, 3}) {
		t.Fatalf("replicas = %v, want [2 1 3]", partition.Replica)
	}
	if !reflect.DeepEqual(partition.LogDirs, []string{"d1", "d2", "d1"}) {
		t.Fatalf("log_dirs = %v, want [d1 d2 d1]", partition.LogDirs)
	}
}

// TestRFExpansionRejectsInsufficientBrokers 检查 broker 数不足时不会切片越界。
func TestRFExpansionRejectsInsufficientBrokers(t *testing.T) {
	rf := &topicRFPlan{
		topicReassignment: topicReassignment{
			currentPlan: reassignmentPlan{Partitions: []partitionAssignment{{Replica: []int32{1}, LogDirs: []string{"d1"}}}},
			brokers:     map[int32]*topic.Broker{1: {}},
		},
		newRF: 2,
	}
	if err := rf.buildTargetPlan(); err == nil {
		t.Fatal("buildTargetPlan accepted insufficient brokers")
	}
}

// TestRFShrinkKeepsExistingReplicaPrefix 检查缩容沿用当前副本顺序和对应日志目录。
func TestRFShrinkKeepsExistingReplicaPrefix(t *testing.T) {
	rf := &topicRFPlan{
		topicReassignment: topicReassignment{
			currentPlan: reassignmentPlan{Version: 1, Partitions: []partitionAssignment{{
				Topic: "orders", Partition: 0,
				Replica: []int32{4, 2, 3}, LogDirs: []string{"d4", "d2", "d3"},
			}}},
		},
		newRF: 2,
	}
	if err := rf.buildTargetPlan(); err != nil {
		t.Fatalf("buildTargetPlan returned an error: %v", err)
	}
	partition := rf.targetPlan.Partitions[0]
	if !reflect.DeepEqual(partition.Replica, []int32{4, 2}) {
		t.Fatalf("replicas = %v, want [4 2]", partition.Replica)
	}
	if !reflect.DeepEqual(partition.LogDirs, []string{"d4", "d2"}) {
		t.Fatalf("log_dirs = %v, want [d4 d2]", partition.LogDirs)
	}
}

// TestRFPlanRejectsReplicaLogDirMismatch 检查 replicas 与 log_dirs 长度不同时返回错误。
func TestRFPlanRejectsReplicaLogDirMismatch(t *testing.T) {
	rf := &topicRFPlan{
		topicReassignment: topicReassignment{currentPlan: reassignmentPlan{Partitions: []partitionAssignment{{Replica: []int32{1, 2}}}}},
		newRF:             1,
	}
	if err := rf.buildTargetPlan(); err == nil {
		t.Fatal("buildTargetPlan accepted replicas/log_dirs mismatch")
	}
}

// TestParseTargetRFValidatesFormatAndRange 检查目标 RF 参数解析和边界。
func TestParseTargetRFValidatesFormatAndRange(t *testing.T) {
	target, err := parseTargetRF(" rf:3 ")
	if err != nil || target != 3 {
		t.Fatalf("parseTargetRF() = %d, %v; want 3", target, err)
	}
	for _, input := range []string{"", "rf", "rf:1", "rf:32768", "other:3", "rf:x"} {
		if _, err := parseTargetRF(input); err == nil {
			t.Errorf("parseTargetRF(%q) accepted invalid input", input)
		}
	}
}
