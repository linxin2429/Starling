package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/clock"
)

func testConfig() app.Config {
	cfg := app.DefaultConfig("test-svc")
	cfg.Env = app.EnvTest
	cfg.Admin.Addr = "127.0.0.1:0"
	cfg.Admin.EnablePprof = true
	cfg.Shutdown.DrainDelay = 0
	cfg.Shutdown.Timeout = 5 * time.Second
	return cfg
}

func newApp(t *testing.T, cfg app.Config, opts ...app.Option) *app.App {
	t.Helper()
	opts = append([]app.Option{
		app.WithLogWriter(io.Discard),
		app.WithoutDefaultLogger(),
		app.WithSignals(syscall.SIGUSR2),
	}, opts...)
	a, err := app.New(context.Background(), cfg, opts...)
	require.NoError(t, err)
	return a
}

// blocking 返回一个阻塞到 ctx 取消的组件，并在开始运行时关闭 started。
func blocking(name string, started chan<- struct{}) app.Component {
	return app.ComponentFunc(name, func(ctx context.Context) error {
		if started != nil {
			close(started)
		}
		<-ctx.Done()
		return nil
	})
}

func httpDo(t *testing.T, method, url, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, url, strings.NewReader(body))
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(b)
}

func runAsync(ctx context.Context, a *app.App) <-chan error {
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	return done
}

func TestRunLifecycleAndAdminEndpoints(t *testing.T) {
	t.Parallel()
	a := newApp(t, testConfig())
	var (
		mu    sync.Mutex
		order []string
	)
	record := func(name string, err error) func(context.Context) error {
		return func(context.Context) error {
			mu.Lock()
			defer mu.Unlock()
			order = append(order, name)
			return err
		}
	}
	a.OnStop("first", record("first", nil))
	a.OnStop("second", record("second", errors.New("清理失败也不影响退出")))
	started := make(chan struct{})
	a.Add(blocking("worker", started))

	ctx, cancel := context.WithCancel(context.Background())
	done := runAsync(ctx, a)
	<-started
	base := "http://" + a.AdminAddr()

	code, body := httpDo(t, http.MethodGet, base+"/healthz", "")
	assert.Equal(t, http.StatusOK, code)
	assert.Contains(t, body, `"UP"`)
	require.Eventually(t, func() bool {
		c, _ := httpDo(t, http.MethodGet, base+"/readyz", "")
		return c == http.StatusOK
	}, 5*time.Second, 10*time.Millisecond)

	_, body = httpDo(t, http.MethodGet, base+"/metrics", "")
	assert.Contains(t, body, "iot_build_info")
	_, body = httpDo(t, http.MethodGet, base+"/buildinfo", "")
	assert.Contains(t, body, `"goVersion"`)
	code, _ = httpDo(t, http.MethodGet, base+"/debug/pprof/", "")
	assert.Equal(t, http.StatusOK, code)

	_, body = httpDo(t, http.MethodGet, base+"/loglevel", "")
	assert.Contains(t, body, "INFO")
	code, body = httpDo(t, http.MethodPut, base+"/loglevel", `{"level":"debug"}`)
	assert.Equal(t, http.StatusOK, code)
	assert.Contains(t, body, "DEBUG")
	code, _ = httpDo(t, http.MethodPut, base+"/loglevel", `{"level":"loud"}`)
	assert.Equal(t, http.StatusBadRequest, code)
	code, _ = httpDo(t, http.MethodPut, base+"/loglevel", `not-json`)
	assert.Equal(t, http.StatusBadRequest, code)

	cancel()
	require.NoError(t, <-done)
	assert.Equal(t, []string{"second", "first"}, order, "清理函数按注册逆序执行")
	assert.False(t, a.Health().Ready())
}

func TestComponentErrorTriggersShutdown(t *testing.T) {
	t.Parallel()
	a := newApp(t, testConfig())
	var stopped bool
	a.Add(
		app.ComponentFunc("bad", func(context.Context) error { return errors.New("启动失败") }),
		app.ComponentFunc("good", func(ctx context.Context) error { <-ctx.Done(); stopped = true; return nil }),
	)
	err := a.Run(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "组件 bad")
	assert.True(t, stopped, "其他组件应被取消")
}

func TestDrainDelayUsesClock(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	cfg.Shutdown.DrainDelay = 10 * time.Second
	fake := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	a := newApp(t, cfg, app.WithClock(fake))
	started := make(chan struct{})
	a.Add(blocking("worker", started))

	ctx, cancel := context.WithCancel(context.Background())
	done := runAsync(ctx, a)
	<-started
	cancel()
	require.Eventually(t, func() bool { return fake.Waiters() == 1 }, 5*time.Second, time.Millisecond)
	select {
	case <-done:
		t.Fatal("摘流等待期间不应退出")
	default:
	}
	fake.Advance(10 * time.Second)
	require.NoError(t, <-done)
}

func TestComponentExitDuringDrain(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	cfg.Shutdown.DrainDelay = time.Hour
	fake := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	a := newApp(t, cfg, app.WithClock(fake))
	release := make(chan struct{})
	started := make(chan struct{})
	a.Add(app.ComponentFunc("worker", func(context.Context) error {
		close(started)
		<-release // 不依赖 ctx，模拟摘流期间组件自行结束
		return nil
	}))

	ctx, cancel := context.WithCancel(context.Background())
	done := runAsync(ctx, a)
	<-started
	cancel()
	require.Eventually(t, func() bool { return fake.Waiters() == 1 }, 5*time.Second, time.Millisecond)
	close(release)
	select {
	case err := <-done:
		require.NoError(t, err, "组件在摘流期间退出时应立即完成退出，不应等待超时")
	case <-time.After(3 * time.Second):
		t.Fatal("摘流期间组件退出后 Run 未返回")
	}
}

func TestShutdownTimeout(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	cfg.Shutdown.Timeout = 50 * time.Millisecond
	a := newApp(t, cfg)
	stuck := make(chan struct{})
	t.Cleanup(func() { close(stuck) })
	started := make(chan struct{})
	a.Add(app.ComponentFunc("stuck", func(context.Context) error { close(started); <-stuck; return nil }))

	ctx, cancel := context.WithCancel(context.Background())
	done := runAsync(ctx, a)
	<-started
	cancel()
	err := <-done
	require.Error(t, err)
	assert.Contains(t, err.Error(), "退出超时")
}

func TestAdminPortInUse(t *testing.T) {
	t.Parallel()
	first := newApp(t, testConfig())
	started := make(chan struct{})
	first.Add(blocking("worker", started))
	ctx, cancel := context.WithCancel(context.Background())
	done := runAsync(ctx, first)
	<-started

	cfg := testConfig()
	cfg.Admin.Addr = first.AdminAddr()
	second := newApp(t, cfg)
	var cleaned bool
	second.OnStop("res", func(context.Context) error { cleaned = true; return nil })
	err := second.Run(context.Background())
	require.Error(t, err)
	assert.True(t, cleaned, "启动失败也要执行清理")

	cancel()
	require.NoError(t, <-done)
}

func TestNewRejectsInvalidConfig(t *testing.T) {
	t.Parallel()
	bad := []func(*app.Config){
		func(c *app.Config) { c.Name = "" },
		func(c *app.Config) { c.Env = "qa" },
		func(c *app.Config) { c.Shutdown.Timeout = 0 },
		func(c *app.Config) { c.Log.Level = "loud" },
		func(c *app.Config) { c.Telemetry.SampleRatio = 3 },
	}
	for i, mutate := range bad {
		cfg := testConfig()
		mutate(&cfg)
		_, err := app.New(context.Background(), cfg, app.WithLogWriter(io.Discard), app.WithoutDefaultLogger())
		assert.Error(t, err, "case %d", i)
	}
}

func TestAccessorsAndNoAdmin(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	cfg.Admin.Addr = ""
	a := newApp(t, cfg)
	assert.Equal(t, "test-svc", a.Config().Name)
	assert.NotNil(t, a.Logger())
	assert.NotNil(t, a.LevelVar())
	assert.NotNil(t, a.Metrics())
	assert.NotNil(t, a.Clock())
	assert.Empty(t, a.AdminAddr())
	assert.False(t, cfg.IsProd())

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.NoError(t, a.Run(ctx), "无组件、无管理端口时可正常启动退出")
}

func TestRealSignalTriggersGracefulShutdown(t *testing.T) {
	t.Parallel()
	// 仅本用例监听 SIGUSR1，其余用例使用 SIGUSR2，互不干扰。
	a := newApp(t, testConfig(), app.WithSignals(syscall.SIGUSR1))
	started := make(chan struct{})
	a.Add(blocking("worker", started))
	done := runAsync(context.Background(), a)
	<-started
	require.NoError(t, syscall.Kill(syscall.Getpid(), syscall.SIGUSR1))
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("收到信号后未退出")
	}
}

func TestLogSamplingDropMetric(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	assert.True(t, cfg.Log.Sampling.Enabled, "服务进程默认开启日志采样")
	cfg.Log.Sampling.First = 1
	cfg.Log.Sampling.Thereafter = 0
	a := newApp(t, cfg, app.WithClock(clock.NewFake(time.Unix(1_700_000_000, 0))))
	for range 3 {
		a.Logger().Info("重复的高频日志")
	}
	a.Logger().Error("错误不采样")
	a.Logger().Error("错误不采样")

	families, err := a.Metrics().Gather()
	require.NoError(t, err)
	got := map[string]float64{}
	for _, f := range families {
		if f.GetName() != "iot_log_sampling_dropped_total" {
			continue
		}
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "level" {
					got[l.GetValue()] = m.GetCounter().GetValue()
				}
			}
		}
	}
	assert.Equal(t, map[string]float64{"INFO": 2}, got)
}

func TestAccessLoggerNotSampled(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
	cfg.Log.Sampling.First = 1
	cfg.Log.Sampling.Thereafter = 0
	var out bytes.Buffer
	a := newApp(t, cfg, app.WithLogWriter(&out), app.WithClock(clock.NewFake(time.Unix(1_700_000_000, 0))))
	for range 3 {
		a.AccessLogger().Info("HTTP 请求")
		a.Logger().Info("重复的高频日志")
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	var access, sampled int
	for _, l := range lines {
		var rec map[string]any
		require.NoError(t, json.Unmarshal([]byte(l), &rec), l)
		assert.Equal(t, "test-svc", rec["service"], "访问日志带相同的固定字段")
		switch rec["msg"] {
		case "HTTP 请求":
			access++
		case "重复的高频日志":
			sampled++
		}
	}
	assert.Equal(t, 3, access, "访问日志不采样")
	assert.Equal(t, 1, sampled, "进程日志器仍按配置采样")
}
