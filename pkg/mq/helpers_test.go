package mq

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/dengxinlin/iot-platform/pkg/testutil/mqtest"
)

// testEnv 是单元测试环境：进程内 NATS、独立的指标注册表与追踪记录器。
type testEnv struct {
	url   string
	conn  *Conn
	reg   *prometheus.Registry
	spans *tracetest.SpanRecorder
	tp    *sdktrace.TracerProvider
}

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func newEnv(t *testing.T, opts ...Option) *testEnv {
	t.Helper()
	url := mqtest.RunServer(t)
	return newEnvAt(t, url, opts...)
}

func newEnvAt(t *testing.T, url string, opts ...Option) *testEnv {
	t.Helper()
	env := &testEnv{url: url, reg: prometheus.NewRegistry(), spans: tracetest.NewSpanRecorder()}
	env.tp = sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(env.spans))
	cfg := DefaultConfig()
	cfg.Servers = []string{url}
	cfg.Name = "mq-test"
	cfg.Partitions = 2
	cfg.ReconnectWait = 20 * time.Millisecond
	cfg.ReconnectJitter = time.Millisecond
	all := append([]Option{
		WithLogger(quietLogger()), WithRegisterer(env.reg), WithTracerProvider(env.tp),
	}, opts...)
	conn, err := Connect(t.Context(), cfg, all...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	env.conn = conn
	return env
}

// ensureStandard 创建全部标准 stream（文件存储、单副本）。
func (e *testEnv) ensureStandard(t *testing.T) {
	t.Helper()
	require.NoError(t, EnsureStreams(t.Context(), e.conn.js, StandardStreams(e.conn.cfg.Partitions, StreamOptions{})...))
}

// runConsumer 在后台运行消费者，测试结束时取消并等待退出。done 在 Run 返回后关闭，err 返回其结果。
func runConsumer(t *testing.T, c *Consumer) (cancel func(), done <-chan struct{}, result func() error) {
	t.Helper()
	ctx, cancelFn := context.WithCancel(context.Background())
	ch := make(chan struct{})
	var runErr error
	go func() {
		runErr = c.Run(ctx)
		close(ch)
	}()
	t.Cleanup(func() {
		cancelFn()
		select {
		case <-ch:
		case <-time.After(10 * time.Second):
			t.Error("消费者未在 10s 内退出")
		}
	})
	// 等待所有 durable 创建完成，避免 Interest 流在无消费者时丢弃消息。
	for _, s := range c.spec.Streams {
		require.Eventually(t, func() bool {
			_, err := c.conn.js.Consumer(context.Background(), s, c.spec.Durable)
			return err == nil
		}, 5*time.Second, 10*time.Millisecond)
	}
	return cancelFn, ch, func() error { <-ch; return runErr }
}

// streamMsgs 返回 stream 中的全部消息（按序号）。
func streamMsgs(t *testing.T, js jetstream.JetStream, stream string) []*jetstream.RawStreamMsg {
	t.Helper()
	s, err := js.Stream(t.Context(), stream)
	require.NoError(t, err)
	info, err := s.Info(t.Context())
	require.NoError(t, err)
	var out []*jetstream.RawStreamMsg
	for seq := info.State.FirstSeq; seq <= info.State.LastSeq && info.State.Msgs > 0; seq++ {
		m, err := s.GetMsg(t.Context(), seq)
		if err == nil {
			out = append(out, m)
		}
	}
	return out
}

func streamCount(t *testing.T, js jetstream.JetStream, stream string) uint64 {
	t.Helper()
	s, err := js.Stream(t.Context(), stream)
	require.NoError(t, err)
	info, err := s.Info(t.Context())
	require.NoError(t, err)
	return info.State.Msgs
}

// eventuallyStreamCount 断言 stream 中的消息数最终等于 want。Ack / Term 不等待服务端应答，
// WorkQueue 流删除已确认消息是异步的，确认之后立即读取计数可能仍是旧值。
func eventuallyStreamCount(t *testing.T, js jetstream.JetStream, stream string, want uint64, msgAndArgs ...any) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		s, err := js.Stream(t.Context(), stream)
		require.NoError(c, err)
		info, err := s.Info(t.Context())
		require.NoError(c, err)
		assert.Equal(c, want, info.State.Msgs)
	}, 10*time.Second, 10*time.Millisecond, msgAndArgs...)
}

func payload(s string) *wrapperspb.StringValue { return wrapperspb.String(s) }
