//go:build integration

// Package scheduler 验证真实进程的强制退出、网络中断与恢复。
package scheduler

import (
	"os"
	"testing"

	"github.com/linxin2429/Starling/test/integration/scheduler/testutil"
)

var suite testutil.Suite

func TestMain(m *testing.M) { os.Exit(suite.Run(m)) }
