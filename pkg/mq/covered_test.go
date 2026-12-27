package mq

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCoveredUntil(t *testing.T) {
	t.Parallel()
	checkCoveredUntil(t, newEnv(t).conn, jetstream.MemoryStorage)
}

func gapStreamWithLimit(t *testing.T, conn *Conn, storage jetstream.StorageType) jetstream.Stream {
	t.Helper()
	stream, err := conn.js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name: gapStream, Subjects: []string{"gap.>"}, MaxMsgs: 1, Storage: storage,
	})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.js.DeleteStream(context.Background(), gapStream)) })
	return stream
}

// checkCoveredUntil 通过 MaxMsgs 挤掉首条匹配消息。被删除消息可能已确认、未投递或已投递未确认，
// 不能依赖只消费部分 subject 的 durable 的 AckFloor 来区分这三种情形。
func checkCoveredUntil(t *testing.T, conn *Conn, storage jetstream.StorageType) {
	t.Helper()
	for _, tt := range []struct {
		name                      string
		deliver, ack, keep, purge bool
		offset                    time.Duration
		gap                       bool
	}{
		{name: "未删除", keep: true},
		{name: "匹配消息已确认", deliver: true, ack: true, offset: 1},
		{name: "未投递且未覆盖", offset: -1, gap: true},
		{name: "未投递但已覆盖", offset: 1},
		{name: "恰好覆盖", offset: 0},
		{name: "投递后未确认", deliver: true, offset: -1, gap: true},
		{name: "已清空且未覆盖", purge: true, offset: -1, gap: true},
		{name: "已清空但已覆盖", purge: true, offset: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			stream := gapStreamWithLimit(t, conn, storage)
			var gaps, lookups int
			var covered time.Time
			spec := gapSpec(new(atomic.Int32), func(context.Context) error { gaps++; return nil })
			spec.FilterSubjects = []string{"gap.x"}
			spec.CoveredUntil = func(context.Context) (time.Time, error) { lookups++; return covered, nil }
			c, err := NewConsumer(conn, spec)
			require.NoError(t, err)
			durable, err := c.ensure(ctx, gapStream)
			require.NoError(t, err)
			require.Equal(t, 1, gaps, "新建 durable 始终有缺口")
			require.Zero(t, lookups)
			gaps = 0
			_, err = conn.js.Publish(ctx, "gap.x", []byte("match"))
			require.NoError(t, err)
			if tt.deliver {
				msg, err := durable.Next(jetstream.FetchMaxWait(3 * time.Second))
				require.NoError(t, err)
				if tt.ack {
					require.NoError(t, msg.DoubleAck(ctx))
				}
			}
			if !tt.keep {
				_, err = conn.js.Publish(ctx, "gap.other", []byte("unrelated"))
				require.NoError(t, err)
			}
			if tt.purge {
				require.NoError(t, stream.Purge(ctx))
			}
			info, err := stream.Info(ctx)
			require.NoError(t, err)
			boundary := info.State.FirstTime
			if tt.purge {
				require.Zero(t, info.State.Msgs)
				boundary = info.State.LastTime
			}
			require.False(t, boundary.IsZero())
			covered = boundary.Add(tt.offset)
			_, err = c.ensure(ctx, gapStream)
			require.NoError(t, err)
			assert.Equal(t, !tt.keep, lookups == 1)
			assert.Equal(t, tt.gap, gaps == 1)
		})
	}
	t.Run("覆盖时刻查询失败后恢复", func(t *testing.T) { checkGapRetry(t, conn, storage) })
}

func checkGapRetry(t *testing.T, conn *Conn, storage jetstream.StorageType) {
	t.Helper()
	ctx := t.Context()
	gapStreamWithLimit(t, conn, storage)
	var handled, gaps, lookups atomic.Int32
	var healthy atomic.Bool
	spec := gapSpec(&handled, func(context.Context) error { gaps.Add(1); return nil })
	spec.CoveredUntil = func(context.Context) (time.Time, error) {
		if !healthy.Load() {
			lookups.Add(1)
			return time.Time{}, errors.New("覆盖记录暂不可读")
		}
		return time.Time{}, nil
	}
	c, err := NewConsumer(conn, spec)
	require.NoError(t, err)
	durable, err := c.ensure(ctx, gapStream)
	require.NoError(t, err)
	for range 2 {
		_, err = conn.js.Publish(ctx, "gap.x", []byte("match"))
		require.NoError(t, err)
	}
	spec.MaxAckPending = 2
	c, err = NewConsumer(conn, spec)
	require.NoError(t, err)
	startConsumer(t, c)
	require.Eventually(t, func() bool { return lookups.Load() >= 2 }, 5*time.Second, 5*time.Millisecond)
	info, err := durable.Info(ctx)
	require.NoError(t, err)
	assert.Equal(t, DefaultMaxAckPending, info.Config.MaxAckPending, "失败期间不能更新 durable")
	assert.Zero(t, info.Delivered.Consumer, "失败期间不能拉取")
	assert.Equal(t, int32(1), gaps.Load(), "只有新建时回调")
	healthy.Store(true)
	require.Eventually(t, func() bool { return handled.Load() == 1 }, 5*time.Second, 5*time.Millisecond)
	assert.Equal(t, int32(2), gaps.Load(), "覆盖为零时按有缺口处理")
	info, err = durable.Info(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, info.Config.MaxAckPending)
}

func TestCoveredUntilValidation(t *testing.T) {
	t.Parallel()
	spec := gapSpec(new(atomic.Int32), nil)
	spec.CoveredUntil = func(context.Context) (time.Time, error) { return time.Unix(10, 0), nil }
	_, err := NewConsumer(nil, spec)
	require.ErrorContains(t, err, "OnGap")
	c := &Consumer{spec: spec}
	reason, err := c.gapReason(t.Context(), &jetstream.StreamState{FirstSeq: 3}, 2)
	require.NoError(t, err)
	assert.Contains(t, reason, "R = 0001")
	assert.Contains(t, reason, "w = 1970-01-01T00:00:10Z")
}
