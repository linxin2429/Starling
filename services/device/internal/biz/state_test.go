package biz

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestSynthesizeState 覆盖第 5.3 节的全表：enabled × 激活与否 × 连接状态（含无行）。
func TestSynthesizeState(t *testing.T) {
	t.Parallel()
	conns := []ConnState{ConnNone, ConnOnline, ConnOffline, ConnSleeping}
	tests := []struct {
		name      string
		enabled   bool
		activated bool
		want      map[ConnState]State
	}{
		{"disabled_inactive", false, false, map[ConnState]State{
			ConnNone: StateDisabled, ConnOnline: StateDisabled, ConnOffline: StateDisabled, ConnSleeping: StateDisabled,
		}},
		{"disabled_activated", false, true, map[ConnState]State{
			ConnNone: StateDisabled, ConnOnline: StateDisabled, ConnOffline: StateDisabled, ConnSleeping: StateDisabled,
		}},
		// 未激活时连接状态不参与合成（激活时间只会提前，正常情况下不会有连接状态行）
		{"enabled_inactive", true, false, map[ConnState]State{
			ConnNone: StateInactive, ConnOnline: StateInactive, ConnOffline: StateInactive, ConnSleeping: StateInactive,
		}},
		{"enabled_activated", true, true, map[ConnState]State{
			ConnNone: StateOffline, ConnOnline: StateOnline, ConnOffline: StateOffline, ConnSleeping: StateSleeping,
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			for _, c := range conns {
				assert.Equal(t, tt.want[c], SynthesizeState(tt.enabled, tt.activated, c), "conn=%q", c)
			}
		})
	}
}

func TestStateNames(t *testing.T) {
	t.Parallel()
	tests := []struct {
		state State
		name  string
	}{
		{StateInactive, "STATE_INACTIVE"},
		{StateOnline, "STATE_ONLINE"},
		{StateOffline, "STATE_OFFLINE"},
		{StateSleeping, "STATE_SLEEPING"},
		{StateDisabled, "STATE_DISABLED"},
	}
	assert.Len(t, States, len(tests))
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.state, States[i], "按取值升序")
			assert.Equal(t, tt.name, tt.state.String())
			got, ok := ParseState(tt.name)
			assert.True(t, ok)
			assert.Equal(t, tt.state, got)
		})
	}
	assert.Equal(t, "STATE_UNSPECIFIED", State(0).String())
	_, ok := ParseState("STATE_UNSPECIFIED")
	assert.False(t, ok)
	_, ok = ParseState("state_online")
	assert.False(t, ok, "枚举名区分大小写")
}
