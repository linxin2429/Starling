//go:build e2e

package main

import (
	"os"
	"testing"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/test/internal/notifycheck"
)

// TestN1 显式选入后要求完整材料。联调日志只保留结论与固定原因码，明细留在受限报告内。
func TestN1(t *testing.T) {
	if !enabled(os.Getenv("IOT_TEST_SUITE")) {
		t.Skip("仅按目录显式运行 interop")
	}
	r := notifycheck.Check(os.Getenv("IOT_N1_DIR"), os.Getenv("IOT_N1_PLAN_SHA256"), clock.Real().Now())
	if r.ExitCode() != 0 {
		t.Fatalf("N1 %s，逐条匹配 %d/%d，问题 %v", r.Result, r.Matched, r.Expected, r.Issues)
	}
	t.Logf("N1 %s，逐条匹配 %d/%d", r.Result, r.Matched, r.Expected)
}
