// 本文件测试本地 reassignment adapter 的命令参数和计划文件处理。
package reassignmentio

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestRunReassignmentScriptPreservesArgumentBoundaries 检查脚本参数不会被拼成 shell 字符串。
func TestRunReassignmentScriptPreservesArgumentBoundaries(t *testing.T) {
	script := filepath.Join(t.TempDir(), "fake-reassignment.sh")
	content := []byte("#!/bin/sh\nprintf '<%s>\\n' \"$@\"\n")
	if err := os.WriteFile(script, content, 0700); err != nil {
		t.Fatalf("写入临时脚本: %v", err)
	}
	output, err := (LocalAdapter{}).RunReassignmentScript(context.Background(), script, "arg with spaces", "--verify")
	if err != nil {
		t.Fatalf("RunReassignmentScript() error = %v", err)
	}
	if output != "<arg with spaces>\n<--verify>" {
		t.Fatalf("script output = %q", output)
	}
}

// TestWriteReassignmentPlanWritesAndReturnsFilesystemErrors 检查计划文件写入和失败错误。
func TestWriteReassignmentPlanWritesAndReturnsFilesystemErrors(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "plans", "plan.json")
	want := []byte(`{"partitions":[]}`)
	if err := (LocalAdapter{}).WriteReassignmentPlan(path, want); err != nil {
		t.Fatalf("WriteReassignmentPlan() error = %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("读取计划文件: %v", err)
	}
	if string(got) != string(want) {
		t.Fatalf("plan content = %q, want %q", got, want)
	}
	blocker := filepath.Join(directory, "not-a-directory")
	if err := os.WriteFile(blocker, []byte("x"), 0600); err != nil {
		t.Fatalf("写入目录冲突文件: %v", err)
	}
	err = (LocalAdapter{}).WriteReassignmentPlan(filepath.Join(blocker, "plan.json"), want)
	if err == nil || !strings.Contains(err.Error(), "创建计划目录") {
		t.Fatalf("WriteReassignmentPlan() error = %v, want directory creation error", err)
	}
}

// TestReassignmentPlanPathRejectsPathSeparators 检查 topic 名称不能越出计划目录。
func TestReassignmentPlanPathRejectsPathSeparators(t *testing.T) {
	if _, err := (LocalAdapter{}).ReassignmentPlanPath(t.TempDir(), "../outside", true); err == nil {
		t.Fatal("ReassignmentPlanPath accepted a path separator")
	}
}
