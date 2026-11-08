package app

import (
	"bytes"
	"context"
	"errors"
	"io"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// closeProbe 记录清理函数与追踪导出关闭的调用情况。
type closeProbe struct {
	order    []string
	otelStop int
}

// newClosableApp 创建管理端口随机、追踪导出关闭函数被替换为计数器的 App。
func newClosableApp(t *testing.T, logOut io.Writer, otelErr error) (*App, *closeProbe) {
	t.Helper()
	cfg := DefaultConfig("close-svc")
	cfg.Env = EnvTest
	cfg.Admin.Addr = "127.0.0.1:0"
	cfg.Shutdown.DrainDelay = 0
	cfg.Shutdown.Timeout = 5 * time.Second
	a, err := New(t.Context(), cfg, WithLogWriter(logOut), WithoutDefaultLogger(), WithSignals(syscall.SIGUSR2))
	require.NoError(t, err)
	p := &closeProbe{}
	orig := a.otelStop
	a.otelStop = func(ctx context.Context) error {
		p.otelStop++
		require.NoError(t, orig(ctx))
		return otelErr
	}
	return a, p
}

func (p *closeProbe) cleanup(name string, err error) func(context.Context) error {
	return func(context.Context) error {
		p.order = append(p.order, name)
		return err
	}
}

func TestCloseBeforeRun(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		cleanErr  error
		otelErr   error
		wantInErr []string
	}{
		{name: "全部成功"},
		{
			name: "清理与追踪导出失败时聚合返回", cleanErr: errors.New("boom"), otelErr: errors.New("flush"),
			wantInErr: []string{"资源清理失败（second）: boom", "关闭追踪导出失败: flush"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			a, p := newClosableApp(t, io.Discard, tt.otelErr)
			a.OnStop("first", p.cleanup("first", nil))
			a.OnStop("second", p.cleanup("second", tt.cleanErr))

			err := a.Close(t.Context())
			if tt.wantInErr == nil {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				for _, s := range tt.wantInErr {
					assert.Contains(t, err.Error(), s)
				}
				require.ErrorIs(t, err, tt.cleanErr)
				require.ErrorIs(t, err, tt.otelErr)
			}
			assert.Equal(t, []string{"second", "first"}, p.order, "清理函数按登记逆序执行")
			assert.Equal(t, 1, p.otelStop, "追踪导出被关闭")

			require.NoError(t, a.Close(t.Context()), "再次 Close 为无操作")
			assert.Len(t, p.order, 2)
			assert.Equal(t, 1, p.otelStop)

			require.ErrorIs(t, a.Run(t.Context()), errClosed, "Close 之后不能再 Run")
			assert.Len(t, p.order, 2, "Run 被拒绝时不会再次释放")
			assert.Empty(t, a.AdminAddr(), "Run 被拒绝时不启动管理端口")
		})
	}
}

func TestCloseAfterRunIsNoop(t *testing.T) {
	t.Parallel()
	a, p := newClosableApp(t, io.Discard, nil)
	a.OnStop("res", p.cleanup("res", nil))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, a.Run(ctx))
	assert.Equal(t, []string{"res"}, p.order)
	assert.Equal(t, 1, p.otelStop)

	require.NoError(t, a.Close(t.Context()))
	assert.Equal(t, []string{"res"}, p.order, "Run 已释放资源，Close 不重复执行清理")
	assert.Equal(t, 1, p.otelStop, "Run 已关闭追踪导出，Close 不重复关闭")
	require.ErrorIs(t, a.Run(t.Context()), errClosed, "Run 只能运行一次")
}

func TestRunLogsReleaseFailures(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	a, p := newClosableApp(t, &logs, errors.New("flush"))
	a.OnStop("res", p.cleanup("res", errors.New("boom")))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, a.Run(ctx), "释放失败只记录日志，不改变 Run 的结果")
	assert.Equal(t, 1, p.otelStop)
	out := logs.String()
	assert.Contains(t, out, `"msg":"资源清理失败"`)
	assert.Contains(t, out, `"resource":"res"`)
	assert.Contains(t, out, `"msg":"关闭追踪导出失败"`)
}
