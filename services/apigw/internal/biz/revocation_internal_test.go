package biz

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/linxin2429/Starling/pkg/clock"
)

func TestUnknownWait(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC)
	g := &Guard{clock: clock.NewFake(start), cfg: GuardConfig{UnknownWait: time.Second}}
	assert.Equal(t, time.Second, g.unknownWait(context.Background()), "没有截止时间时取 unknown_wait")
	cases := map[time.Duration]time.Duration{
		10 * time.Second: time.Second,            // 20% 为 2s，取 unknown_wait
		2 * time.Second:  400 * time.Millisecond, // 不超过剩余截止时间的 20%
		-time.Second:     0,                      // 已过截止时间
	}
	for remaining, want := range cases {
		// 只读取截止时间，不等待（ctx 的计时与 Fake 时钟无关）
		ctx, cancel := context.WithDeadline(context.Background(), start.Add(remaining))
		assert.Equal(t, want, g.unknownWait(ctx), remaining)
		cancel()
	}
}
