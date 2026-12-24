//go:build e2e

package pipeline

import (
	"os"
	"os/signal"
	"syscall"
	"testing"
)

// TestLoadPipeline 的部署、权限和凭据由独立脚本限制。本机 e2e 运行不触发压测。
func TestLoadPipeline(t *testing.T) {
	if os.Getenv("IOT_TEST_SUITE") != "load" || os.Getenv("IOT_LOAD_ACTION") == "" {
		t.Skip("使用 make load 执行")
	}
	ctx, cancel := signal.NotifyContext(t.Context(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx); err != nil {
		t.Fatal(err)
	}
}
