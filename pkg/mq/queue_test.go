package mq

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

func TestMsgQueueGather(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewFake(time.Unix(0, 0))
		ctx := t.Context()
		q := newMsgQueue(3)
		defer q.close()
		out := make(chan []*queued, 2)
		for range 2 {
			go func() { out <- q.pop(ctx, clk, time.Second) }()
		}
		require.True(t, q.push(queueMsg{id: 0}))
		synctest.Wait()
		require.Equal(t, 1, clk.Waiters(), "只有一个协程凑批")
		require.True(t, q.waitFetch(ctx))
		require.True(t, q.push(queueMsg{id: 1}))
		clk.Advance(time.Second - time.Nanosecond)
		synctest.Wait()
		require.Empty(t, out)
		q.setPaused(true)
		synctest.Wait()
		require.Zero(t, clk.Waiters(), "暂停中止凑批")
		require.True(t, q.push(queueMsg{id: 2}), "暂停前的拉取仍可完成")
		clk.Advance(time.Second)
		synctest.Wait()
		require.Empty(t, out)
		require.Len(t, q.waiting(), 3)
		q.setPaused(false)
		full := <-out
		require.Len(t, full, 3)
		for i, it := range full {
			assert.Equal(t, i, it.msg.(queueMsg).id)
		}
		require.True(t, q.push(queueMsg{id: 3}))
		synctest.Wait()
		clk.Advance(time.Second)
		last := <-out
		require.Len(t, last, 1)
		assert.Equal(t, 3, last[0].msg.(queueMsg).id)
		assert.Zero(t, clk.Waiters())
	})
}

func TestMsgQueueOrderedHold(t *testing.T) {
	t.Parallel()
	q := newMsgQueue(2)
	for i := range 8 {
		require.True(t, q.push(queueMsg{id: i}))
	}
	batches := make([][]*queued, 0, 3)
	for range 3 {
		batches = append(batches, q.pop(t.Context(), nil, 0))
	}
	require.False(t, q.hold(batches[0]), "未暂停时不保留")
	q.setPaused(true)
	var wg sync.WaitGroup
	for _, batch := range batches {
		wg.Go(func() {
			assert.True(t, q.hold(batch))
			clear(batch)
		})
	}
	wg.Wait()
	q.setPaused(false)
	for i := range 4 {
		items := q.pop(t.Context(), nil, 0)
		for j, it := range items {
			assert.Equal(t, i*2+j, it.msg.(queueMsg).id)
			assert.Equal(t, i < 3, it.held)
		}
	}
	q.setPaused(true)
	require.True(t, q.push(queueMsg{id: 8}))
	assert.Empty(t, q.close(), "暂停时不交还消息")
	assert.True(t, q.hold([]*queued{{msg: queueMsg{id: 9}}}), "退出时已在处理的 Hold 消息也不确认")
	assert.Empty(t, q.waiting())
}

func TestMsgQueueCancel(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewFake(time.Unix(0, 0))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		q := newMsgQueue(10)
		require.True(t, q.push(queueMsg{}))
		pull := make(chan bool, 1)
		go func() { pull <- q.waitFetch(ctx) }()
		synctest.Wait()
		require.Empty(t, pull, "本地队列未取空，不允许无界预取")
		pop := make(chan []*queued, 1)
		go func() { pop <- q.pop(ctx, clk, time.Second) }()
		synctest.Wait()
		require.True(t, <-pull, "凑批期间允许拉取不足的部分")
		cancel()
		assert.Empty(t, <-pop)
		assert.Len(t, q.close(), 1)
		paused := newMsgQueue(1)
		paused.setPaused(true)
		go func() { pull <- paused.waitFetch(t.Context()) }()
		synctest.Wait()
		require.Empty(t, pull)
		paused.close()
		assert.False(t, <-pull)
	})
}
