//go:build integration && chaos

package server

import "testing"

// TestWriterRecoveryLong 使用正式的五分钟依赖中断和十分钟数据目录空间不足窗口。
func TestWriterRecoveryLong(t *testing.T) {
	recoveryTests(t, true)
}
