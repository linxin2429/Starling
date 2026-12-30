package pipeline

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

func TestMeasuredWindows(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count int
	}{{outage, 45}, {columnSets, 75}} {
		t.Run(tc.name, func(t *testing.T) {
			l := testLayout(t, tc.name)
			r := report{ID: l.runID, Valid: true, Scenario: tc.name, Devices: l.devices()}
			for i := range tc.count {
				phase := "steady"
				if tc.name == columnSets {
					phase = []string{"steady", "outage", "catch-up"}[i/30]
				}
				r.Minutes = append(r.Minutes, loadMinute{Phase: phase, At: 12345 + int64(i)*60000, Actual: 600000})
			}
			require.NoError(t, r.check(l, nil))
			for _, i := range []int{0, 29, 30, tc.count - 1} {
				saved := r.Minutes[i]
				r.Minutes[i].Phase = "extra"
				require.ErrorIs(t, r.check(l, nil), errInvalid)
				r.Minutes[i] = saved
				r.Minutes[i].At--
				require.ErrorIs(t, r.check(l, nil), errInvalid)
				r.Minutes[i] = saved
				for _, n := range []int{0, 593999, 606001} {
					r.Minutes[i].Actual = n
					require.ErrorIs(t, r.check(l, nil), errInvalid)
				}
				r.Minutes[i] = saved
			}
			r.Minutes = r.Minutes[:30]
			require.ErrorIs(t, r.check(l, nil), errInvalid)
		})
	}
}

func TestReplaySamplesAndPresence(t *testing.T) {
	ctx := t.Context()
	e, _ := timedFault(t, redelivery)
	r := report{ID: e.l.runID, Scenario: redelivery, Devices: e.l.devices(), Valid: true}
	require.ErrorIs(t, r.check(e.l, nil), errInvalid)
	r.Replayed = 1
	require.NoError(t, r.check(e.l, nil))
	downlink := filepath.Join(e.l.runDir, "verify-downlink.json")
	for _, executed := range []int{-1, 0, 11} {
		require.NoError(t, writeJSON(downlink, map[string]int{"repeated_ids": 10, "repeated_executed_ids": executed}))
		require.ErrorIs(t, e.repeats(), errInvalid)
	}
	pre := filepath.Join(e.l.runDir, "verify-presence-before-replay.json")
	file := filepath.Join(e.l.runDir, "verify-presence.json")
	require.NoError(t, e.beforeReplay(ctx, e.clk.Now()))
	require.FileExists(t, pre)
	require.NoFileExists(t, file)
	require.Error(t, e.afterReplay(ctx))
	require.NoError(t, writeJSON(file, map[string]int{"connected": 6, "online": 6}))
	require.ErrorIs(t, e.afterReplay(ctx), errFailed)
	e.l.Groups = []group{{Count: 6}}
	require.NoError(t, e.afterReplay(ctx))
	require.Equal(t, 6.0, e.r.Metrics["replay.connected"])
	require.Greater(t, e.r.Events["presence_after_replay"], e.r.Events["presence_before_replay"])
	require.NoError(t, waitUntil(ctx, e.clk, time.UnixMilli(e.t.Phases[1].End).Add(-16*time.Second)))
	require.ErrorIs(t, e.afterReplay(ctx), errInvalid)
	e.t.Phases = nil
	require.Error(t, e.afterReplay(ctx))
}

func TestRecoveryBudget(t *testing.T) {
	e, _ := timedFault(t, outage)
	start := e.clk.Now()
	ctx := t.Context()
	e.r.event("adapter_stop", start)
	resume := start.Add(30 * time.Minute)
	e.r.event("adapter_resume", resume)
	require.ErrorIs(t, e.outageMetrics(ctx), errInvalid)
	e.r.event("adapter_ready", resume.Add(15*time.Minute+time.Millisecond))
	require.ErrorIs(t, e.outageMetrics(ctx), errFailed)
	e.r.event("adapter_ready", resume.Add(time.Second))
	e.monitor = promMonitor(t, func(_, _ string) string { return "2" })
	require.ErrorContains(t, e.outageMetrics(ctx), "复位", "单个计数器复位不能被跨副本相加掩盖")
	for _, tc := range []struct {
		end  string
		want error
	}{{"1", errInvalid}, {"3", errFailed}} {
		e.monitor = promMonitor(t, func(expr, at string) string {
			if strings.Contains(expr, "resets(") {
				return "0"
			}
			if strings.Contains(expr, "term|dlq") && at == resume.Add(15*time.Minute).UTC().Format(time.RFC3339Nano) {
				return tc.end
			}
			return "2"
		})
		require.ErrorIs(t, e.outageMetrics(ctx), tc.want)
	}
	require.ErrorIs(t, e.awaitFloors(ctx, "late", start.Add(-15*time.Minute-time.Millisecond), nil), errFailed)
	require.NoError(t, e.awaitFloors(ctx, "ontime", start.Add(-15*time.Minute), nil))
	require.Equal(t, 900.0, e.r.Metrics["ontime"])
	require.NoError(t, e.verifyResults(ctx))
	require.Contains(t, e.r.Metrics, "verification_seconds")
}

func TestWriterSequence(t *testing.T) {
	for _, tc := range []struct {
		floor, delivered uint64
		pending          int
		want             bool
	}{
		{21, 21, 0, false},
		{21, 22, 1, false},
		{21, 23, 1, false},
		{22, 22, 1, false},
		{22, 23, 1, true},
		{22, 22, 0, true},
		{19, 22, 0, true},
	} {
		c := &jetstream.ConsumerInfo{NumAckPending: tc.pending}
		c.AckFloor.Consumer, c.AckFloor.Stream, c.Delivered.Stream = 5000, tc.floor, tc.delivered
		require.Equal(t, tc.want, reached(c, 22), "%+v", tc)
	}
}
