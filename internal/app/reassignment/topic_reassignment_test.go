// 本文件测试 reassignment 状态输出解析和执行超时常量。
package reassignment

import (
	"testing"
	"time"
)

// TestParseVerifyOutputRecognizesStates 检查 Kafka verify 输出状态识别。
func TestParseVerifyOutputRecognizesStates(t *testing.T) {
	state, err := parseReassignmentVerification("Reassignment of partition foo-0 is in progress")
	if err != nil || !state.inProgress || state.completed {
		t.Fatalf("unexpected in-progress result: state=%+v err=%v", state, err)
	}
	state, err = parseReassignmentVerification("Reassignment completed successfully")
	if err != nil || state.inProgress || !state.completed {
		t.Fatalf("unexpected completed result: state=%+v err=%v", state, err)
	}
}

// TestParseVerifyOutputRejectsUnknownState 检查未知输出会作为解析错误返回。
func TestParseVerifyOutputRejectsUnknownState(t *testing.T) {
	if _, err := parseReassignmentVerification("unexpected Kafka output"); err == nil {
		t.Fatal("parseReassignmentVerification accepted an unknown state")
	}
}

// TestReassignmentTimeoutMatchesSDD 检查轮询上限与 SDD 规定的十分钟一致。
func TestReassignmentTimeoutMatchesSDD(t *testing.T) {
	if reassignmentTimeout != 10*time.Minute {
		t.Fatalf("reassignmentTimeout = %s, want 10m", reassignmentTimeout)
	}
}
