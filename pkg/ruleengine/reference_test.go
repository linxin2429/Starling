package ruleengine

import (
	"testing"
	"time"
)

// TestReferenceHoldSequence 原样复现规则运行时设计第 7.1 节的 80/78 ℃ 序列，时间 0 对应 10:00。
// 每一步都经过状态序列化与恢复，旧代到期在新一段等待期间重投两次。
func TestReferenceHoldSequence(t *testing.T) {
	d := fridge()
	d.Parameters[0].Default, d.Parameters[1].Default = new(decimal(80)), new(decimal(78))
	p := compileTest(t, d)
	const minute = int64(60_000)
	for _, tt := range []struct {
		name  string
		last  float64
		clear bool
	}{
		{"10:11 仍为 77", 77, true},
		{"10:11 同刻回到 79", 79, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := host(t, p)
			h.feed(0, 81)
			stale := h.timers[0]
			if !stale.FireTime.Equal(wall(5 * minute)) {
				t.Fatal("首段截止", stale)
			}
			h.feed(minute, 81)
			h.feed(2*minute, 79)
			if len(h.actions) != 0 || !h.state.FireTime.IsZero() {
				t.Fatal("10:02 应取消首段且不恢复", h.actions, h.state)
			}
			h.feed(3*minute, 81)
			if h.state.Generation <= stale.Generation || !h.state.FireTime.Equal(wall(8*minute)) {
				t.Fatal("10:03 应建立新一段", h.state)
			}
			h.feed(4*minute, 81)
			for range 2 {
				if got := h.wakeWith(stale, wall(5*minute)); got.Changed || !reason(got, "STALE_TIMER") {
					t.Fatal("10:05 旧代到期应忽略", got)
				}
			}
			for _, m := range []int64{5, 6, 7} {
				h.feed(m*minute, 81)
			}
			if len(h.actions) != 0 {
				t.Fatal("10:08 前不得触发", h.actions)
			}
			h.wake()
			h.expect(1, "RAISE", 8*minute)
			h.feed(9*minute, 79)
			h.expect(1, "RAISE", 8*minute)
			h.feed(10*minute, 77)
			if !h.state.FireTime.Equal(wall(11 * minute)) {
				t.Fatal("10:10 应开始恢复", h.state)
			}
			h.feed(11*minute, tt.last)
			h.through(12 * minute)
			if tt.clear {
				h.expect(2, "CLEAR", 11*minute)
			} else {
				h.expect(1, "RAISE", 8*minute)
			}
		})
	}
}

func (h *testHost) expect(count int, signal string, at int64) {
	h.t.Helper()
	if len(h.actions) != count {
		h.t.Fatalf("动作数 %d，应为 %d: %+v", len(h.actions), count, h.actions)
	}
	last := h.actions[count-1]
	if last.Signal != signal || !last.EventTime.Equal(wall(at)) {
		h.t.Fatalf("末次动作 %s @ %s，应为 %s @ %s", last.Signal, last.EventTime.Format(time.RFC3339), signal, wall(at).Format(time.RFC3339))
	}
}
