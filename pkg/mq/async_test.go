package mq

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"

	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func testPublisher(t *testing.T, url string, maxPending int, timeout time.Duration) *Publisher {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Servers, cfg.AsyncMaxPending, cfg.AsyncPublishTimeout = []string{url}, maxPending, timeout
	conn, err := Connect(t.Context(), cfg, WithLogger(quietLogger()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return NewPublisher(conn, PublisherOptions{Service: "svc"})
}

func asyncMessage(t *testing.T) *nats.Msg {
	t.Helper()
	ev := taskEvent("iot.svc.job.run.v1")
	msg, err := NewBuilder("svc", nil, nil).Build(t.Context(), &ev)
	require.NoError(t, err)
	return msg
}

// sendPending 提交后就取消调用方上下文，检查回调不依赖调用方是否仍等待。
func sendPending(t *testing.T, pub *Publisher, msg *nats.Msg) (*PubFuture, <-chan PublishResult) {
	t.Helper()
	completed := make(chan PublishResult, 1)
	var calls atomic.Int32
	ctx, cancel := context.WithCancel(t.Context())
	future, err := pub.PublishMsgAsync(ctx, msg, WithOnDone(func(ack PubAck, err error) {
		if calls.Add(1) == 1 {
			completed <- PublishResult{Ack: ack, Err: err}
		}
	}))
	cancel()
	require.NoError(t, err)
	t.Cleanup(func() { assert.Equal(t, int32(1), calls.Load(), "回调只能执行一次") })
	return future, completed
}

func awaitCallback(t *testing.T, completed <-chan PublishResult) PublishResult {
	t.Helper()
	select {
	case result := <-completed:
		return result
	case <-time.After(10 * time.Second):
		t.Fatal("没有收到异步发布回调")
		return PublishResult{}
	}
}

func TestPublishMsgAsync(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	require.NoError(t, EnsureStreams(t.Context(), env.conn.js, TasksStream(StreamOptions{})))
	pub := NewPublisher(env.conn, PublisherOptions{Service: "svc"})
	msg := asyncMessage(t)
	for _, duplicate := range []bool{false, true} {
		future, completed := sendPending(t, pub, msg)
		got := awaitCallback(t, completed)
		require.NoError(t, got.Err)
		want := PubAck{Stream: StreamTasks, Sequence: 1, Duplicate: duplicate}
		require.Equal(t, want, got.Ack)
		select {
		case <-future.Done():
		default:
			t.Fatal("回调时结果尚不可用")
		}
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				ack, err := future.Result()
				assert.NoError(t, err)
				assert.Equal(t, want, ack)
			})
		}
		wg.Wait()
	}
	require.Len(t, env.spans.Ended(), 2)
	assert.Equal(t, "publish TASKS", env.spans.Ended()[0].Name())
	assert.Empty(t, msg.Header.Get(HeaderTraceparent))
	saved := streamMsgs(t, env.conn.js, StreamTasks)
	require.Len(t, saved, 1)
	assert.Contains(t, saved[0].Header.Get(HeaderTraceparent), env.spans.Ended()[0].SpanContext().TraceID().String())
	assert.Equal(t, 1, testutil.CollectAndCount(env.conn.metrics.publishSeconds))
	assert.Zero(t, env.conn.js.PublishAsyncPending())
}

func TestPublishMsgAsyncDirectErrors(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	pub := NewPublisher(env.conn, PublisherOptions{Service: "svc"})
	var calls atomic.Int32
	callback := WithOnDone(func(PubAck, error) { calls.Add(1) })
	check := func(ctx context.Context, msg *nats.Msg, want error) {
		t.Helper()
		f, err := pub.PublishMsgAsync(ctx, msg, callback)
		require.ErrorIs(t, err, want)
		assert.Nil(t, f)
	}
	check(t.Context(), nil, ErrInvalidEvent)
	for _, key := range []string{HeaderID, HeaderMsgID, HeaderSpecVersion, HeaderTime, HeaderSource, HeaderType, HeaderContentType} {
		msg := asyncMessage(t)
		delete(msg.Header, key)
		check(t.Context(), msg, ErrInvalidEvent)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	check(ctx, asyncMessage(t), context.Canceled)
	msg := asyncMessage(t)
	msg.Reply = "other"
	check(t.Context(), msg, jetstream.ErrAsyncPublishReplySubjectSet)
	require.NoError(t, env.conn.Close(t.Context()))
	check(t.Context(), asyncMessage(t), nats.ErrConnectionClosed)
	assert.Zero(t, calls.Load())
	assert.Equal(t, codes.Error, env.spans.Ended()[0].Status().Code)
}

func TestPublishAsyncTimeoutAndLimit(t *testing.T) {
	t.Parallel()
	checkAsyncTimeoutAndLimit(t, mqtest.RunServer(t))
}

func checkAsyncTimeoutAndLimit(t *testing.T, url string) {
	t.Helper()
	pub := testPublisher(t, url, 1, 600*time.Millisecond)
	cfg := TasksStream(StreamOptions{})
	cfg.NoAck = true // 实际写入，但故意不应答，模拟 PubAck 在传输中丢失
	ctx := t.Context()
	require.NoError(t, EnsureStreams(ctx, pub.conn.js, cfg))
	msg := asyncMessage(t)
	invalid := asyncMessage(t)
	delete(invalid.Header, HeaderID)
	_, err := pub.PublishMsgAsync(ctx, invalid)
	require.ErrorIs(t, err, ErrInvalidEvent)
	f, completed := sendPending(t, pub, msg)
	require.Equal(t, 1, pub.conn.js.PublishAsyncPending())
	var calls atomic.Int32
	_, err = pub.PublishMsgAsync(ctx, asyncMessage(t), WithOnDone(func(PubAck, error) { calls.Add(1) }))
	require.ErrorIs(t, err, ErrPendingLimit)
	assert.False(t, IsNoPubAck(err))
	assert.False(t, IsStreamFull(err))
	got := awaitCallback(t, completed)
	require.ErrorIs(t, got.Err, jetstream.ErrAsyncPublishTimeout)
	_, err = f.Result()
	require.ErrorIs(t, err, jetstream.ErrAsyncPublishTimeout)
	assert.True(t, IsNoPubAck(err))
	assert.False(t, IsStreamFull(err))
	assert.Zero(t, pub.conn.js.PublishAsyncPending())
	assert.Zero(t, calls.Load(), "达到上限时不调用回调")
	assert.InDelta(t, 1, testutil.ToFloat64(pub.conn.metrics.publishErrors.WithLabelValues(StreamTasks, errKindTimeout)), 0)
	cfg.NoAck = false
	require.NoError(t, EnsureStreams(ctx, pub.conn.js, cfg))
	f, completed = sendPending(t, pub, msg)
	got = awaitCallback(t, completed)
	require.NoError(t, got.Err)
	ack, err := f.Result()
	require.NoError(t, err)
	assert.True(t, ack.Duplicate)
	assert.Equal(t, uint64(1), streamCount(t, pub.conn.js, cfg.Name))
}

func TestPublishAsyncConnectionLost(t *testing.T) {
	t.Parallel()
	for _, closing := range []bool{true, false} {
		t.Run(fmt.Sprintf("close=%t", closing), func(t *testing.T) {
			t.Parallel()
			url := mqtest.RunServer(t)
			proxy := mqtest.NewProxy(t, strings.TrimPrefix(url, "nats://"))
			pub := testPublisher(t, "nats://"+proxy.Addr(), 1, 0)
			cfg := TasksStream(StreamOptions{})
			cfg.NoAck = true
			require.NoError(t, EnsureStreams(t.Context(), pub.conn.js, cfg))
			f, completed := sendPending(t, pub, asyncMessage(t))
			eventuallyStreamCount(t, pub.conn.js, cfg.Name, 1)
			if closing {
				pub.conn.nc.Close()
			} else {
				proxy.Cut()
				defer proxy.Restore()
			}
			got := awaitCallback(t, completed)
			require.Error(t, got.Err)
			assert.True(t, IsNoPubAck(got.Err))
			assert.False(t, IsStreamFull(got.Err))
			_, err := f.Result()
			if closing {
				assert.ErrorIs(t, err, nats.ErrConnectionClosed)
			} else {
				assert.ErrorIs(t, err, nats.ErrDisconnected)
			}
			require.Error(t, pub.conn.Flush(t.Context()))
		})
	}
}

func TestPublishAsyncErrorKinds(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name        string
		maxBytes    int64
		maxMsgs     int64
		maxSize     int32
		full, noAck bool
	}{
		{name: "容量用尽", maxBytes: 1, full: true},
		{name: "消息总量用尽", maxMsgs: 1, full: true},
		{name: "单条消息超长", maxSize: 1},
		{name: "流被删除", noAck: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			// 每个场景独享流目录，避免删除后的异步清理与下一个场景同名建流相撞。
			env := newEnv(t)
			pub := NewPublisher(env.conn, PublisherOptions{Service: "svc"})
			cfg := TasksStream(StreamOptions{MaxBytes: tt.maxBytes})
			cfg.MaxMsgs, cfg.MaxMsgSize = tt.maxMsgs, tt.maxSize
			require.NoError(t, EnsureStreams(ctx, env.conn.js, cfg))
			if tt.noAck {
				require.NoError(t, env.conn.js.DeleteStream(ctx, StreamTasks))
			}
			if tt.maxMsgs > 0 {
				_, err := pub.PublishMsg(ctx, asyncMessage(t))
				require.NoError(t, err)
			}
			_, completed := sendPending(t, pub, asyncMessage(t))
			got := awaitCallback(t, completed)
			require.Error(t, got.Err)
			assert.Equal(t, tt.full, IsStreamFull(got.Err), got.Err)
			assert.Equal(t, tt.noAck, IsNoPubAck(got.Err), got.Err)
			_, err := pub.PublishMsg(ctx, asyncMessage(t))
			require.Error(t, err)
			assert.Equal(t, tt.full, IsStreamFull(err), err)
			assert.Equal(t, tt.noAck, IsNoPubAck(err), err)
		})
	}
	assert.False(t, IsStreamFull(errors.New("maximum bytes exceeded")))
	assert.False(t, IsNoPubAck(nil))
}
