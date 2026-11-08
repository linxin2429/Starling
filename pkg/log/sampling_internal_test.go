package log

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestSamplerCounterIncr(t *testing.T) {
	t.Parallel()
	const tick = int64(time.Second)
	base := int64(1_700_000_000) * tick
	tests := []struct {
		name  string
		state uint64
		now   int64
		want  uint64
	}{
		{name: "初始状态进入新窗口", state: 0, now: base, want: 1},
		{name: "同一窗口内累加", state: uint64(base/tick)<<32 | 7, now: base + tick - 1, want: 8},
		{name: "进入下一窗口重新计数", state: uint64(base/tick)<<32 | 7, now: base + tick, want: 1},
		{name: "计数在上限处饱和", state: uint64(base/tick)<<32 | samplerCountMask, now: base, want: samplerCountMask},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var c samplerCounter
			c.state.Store(tt.state)
			assert.Equal(t, tt.want, c.incr(tt.now, tick))
		})
	}
}
