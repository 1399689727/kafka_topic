// 本文件测试 RF 调整计划的稳定选择和边界校验。
package reassignment

import (
	"reflect"
	"testing"

	"kafka_topic/internal/domain/topic"
)

// TestRFExpansionIsDeterministic 检查扩容按 broker ID 排序并稳定分配 log_dirs。
func TestRFExpansionIsDeterministic(t *testing.T) {
	rf := &OperateTopicRF{
		OperateTopic: OperateTopic{
			oldPP: PartitionPlan{Version: 1, Partitions: []PartitionAttr{{
				Topic: "orders", Partition: 0, Replica: []int32{2, 1}, LogDirs: []string{"d1", "d2"},
			}}},
			Brokers: map[int32]*topic.Broker{4: {}, 3: {}, 2: {}, 1: {}},
		},
		NewRF: 3,
	}
	if err := rf.new_plan(); err != nil {
		t.Fatalf("new_plan returned an error: %v", err)
	}
	partition := rf.newPP.Partitions[0]
	if !reflect.DeepEqual(partition.Replica, []int32{2, 1, 3}) {
		t.Fatalf("replicas = %v, want [2 1 3]", partition.Replica)
	}
	if !reflect.DeepEqual(partition.LogDirs, []string{"d1", "d2", "d1"}) {
		t.Fatalf("log_dirs = %v, want [d1 d2 d1]", partition.LogDirs)
	}
}

// TestRFExpansionRejectsInsufficientBrokers 检查 broker 数不足时不会切片越界。
func TestRFExpansionRejectsInsufficientBrokers(t *testing.T) {
	rf := &OperateTopicRF{
		OperateTopic: OperateTopic{
			oldPP:   PartitionPlan{Partitions: []PartitionAttr{{Replica: []int32{1}, LogDirs: []string{"d1"}}}},
			Brokers: map[int32]*topic.Broker{1: {}},
		},
		NewRF: 2,
	}
	if err := rf.new_plan(); err == nil {
		t.Fatal("new_plan accepted insufficient brokers")
	}
}

// TestRFPlanRejectsReplicaLogDirMismatch 检查 replicas 与 log_dirs 长度不同时返回错误。
func TestRFPlanRejectsReplicaLogDirMismatch(t *testing.T) {
	rf := &OperateTopicRF{
		OperateTopic: OperateTopic{oldPP: PartitionPlan{Partitions: []PartitionAttr{{Replica: []int32{1, 2}}}}},
		NewRF:        1,
	}
	if err := rf.new_plan(); err == nil {
		t.Fatal("new_plan accepted replicas/log_dirs mismatch")
	}
}
