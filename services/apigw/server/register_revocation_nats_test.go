package server

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

// linkEnv 是 natsLink 的单测环境：进程内 NATS（初始没有 stream）与 Fake 时钟。
type linkEnv struct {
	url  string
	clk  *clock.Fake
	link *natsLink
}

func newTestLink(t *testing.T) *linkEnv {
	t.Helper()
	url := mqtest.RunServer(t)
	clk := clock.NewFake(time.Unix(0, 0))
	discard := slog.New(slog.DiscardHandler)
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{url}
	l := &natsLink{
		cfg:     cfg,
		opts:    []mq.Option{mq.WithLogger(discard), mq.WithRegisterer(prometheus.NewRegistry()), mq.WithClock(clk)},
		clock:   clk,
		logger:  discard,
		streams: []jetstream.StreamConfig{mq.DomainStream(mq.StreamOptions{}), mq.DLQStream(mq.StreamOptions{})},
		ready:   make(chan struct{}),
	}
	t.Cleanup(func() { _ = l.close(context.Background()) })
	return &linkEnv{url: url, clk: clk, link: l}
}

// ensureStreams 经独立连接创建 DOMAIN 与 DLQ。
func (e *linkEnv) ensureStreams(t *testing.T) {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{e.url}
	c, err := mq.Connect(context.Background(), cfg, mq.WithLogger(slog.New(slog.DiscardHandler)),
		mq.WithRegisterer(prometheus.NewRegistry()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	o := mq.StreamOptions{}
	require.NoError(t, mq.EnsureStreams(context.Background(), c.JetStream(), mq.DomainStream(o), mq.DLQStream(o)))
}

// waitTimers 等待 Fake 时钟上至少有 n 个定时器（被测协程已进入退避等待）。
func (e *linkEnv) waitTimers(t *testing.T, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return e.clk.Waiters() >= n }, 5*time.Second, time.Millisecond)
}

// start 在后台运行 run，返回其结果通道。
func start(ctx context.Context, run func(ctx context.Context) error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	return done
}

// waitExit 断言 run 在限定时间内返回，并返回其结果。
func waitExit(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("组件未在 5s 内退出")
		return nil
	}
}

// blockingComponent 返回运行到 ctx 取消的组件。
func blockingComponent() app.Component {
	return app.ComponentFunc("x", func(ctx context.Context) error {
		<-ctx.Done()
		return nil
	})
}

func TestNATSLinkWaitsForStreams(t *testing.T) {
	t.Parallel()
	e := newTestLink(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var builds atomic.Int32
	runDone := start(ctx, e.link.Run)
	compDone := start(ctx, e.link.Component("x", func(*mq.Conn) (app.Component, error) {
		builds.Add(1)
		return blockingComponent(), nil
	}).Run)

	// 连接成功但 stream 不存在：关闭连接并退避重试，连接不对外可见，依赖连接的组件不创建
	e.waitTimers(t, 1)
	_, ok := e.link.Conn()
	assert.False(t, ok)
	assert.Zero(t, builds.Load())

	e.ensureStreams(t)
	e.clk.Advance(time.Second)
	require.Eventually(t, func() bool { _, ok := e.link.Conn(); return ok }, 5*time.Second, time.Millisecond)
	require.Eventually(t, func() bool { return builds.Load() == 1 }, 5*time.Second, time.Millisecond)

	cancel()
	require.NoError(t, waitExit(t, runDone))
	require.NoError(t, waitExit(t, compDone))
}

func TestNATSLinkComponentRebuild(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		first func() (app.Component, error)
	}{
		{"创建失败后退避重建", func() (app.Component, error) { return nil, errors.New("build 失败") }},
		{"组件意外结束后退避重建", func() (app.Component, error) {
			return app.ComponentFunc("x", func(context.Context) error { return nil }), nil
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newTestLink(t)
			e.ensureStreams(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var builds atomic.Int32
			runDone := start(ctx, e.link.Run)
			compDone := start(ctx, e.link.Component("x", func(*mq.Conn) (app.Component, error) {
				if builds.Add(1) == 1 {
					return tc.first()
				}
				return blockingComponent(), nil
			}).Run)

			e.waitTimers(t, 1)
			assert.Equal(t, int32(1), builds.Load())
			e.clk.Advance(time.Second)
			require.Eventually(t, func() bool { return builds.Load() == 2 }, 5*time.Second, time.Millisecond)

			cancel()
			require.NoError(t, waitExit(t, runDone))
			require.NoError(t, waitExit(t, compDone))
		})
	}
}

func TestNATSLinkClosedForGood(t *testing.T) {
	t.Parallel()
	t.Run("连接永久关闭时 Run 返回错误", func(t *testing.T) {
		t.Parallel()
		e := newTestLink(t)
		e.ensureStreams(t)
		done := start(context.Background(), e.link.Run)
		conn, ok := e.link.wait(context.Background())
		require.True(t, ok)
		conn.NATS().Close() // 模拟 nats.go 放弃重连
		require.Error(t, waitExit(t, done))
	})
	t.Run("ctx 取消时正常退出", func(t *testing.T) {
		t.Parallel()
		e := newTestLink(t)
		e.ensureStreams(t)
		ctx, cancel := context.WithCancel(context.Background())
		done := start(ctx, e.link.Run)
		_, ok := e.link.wait(context.Background())
		require.True(t, ok)
		cancel()
		require.NoError(t, waitExit(t, done))
	})
}
