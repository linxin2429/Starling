package ledger

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
)

func TestHistogramBounds(t *testing.T) {
	for d := time.Duration(1); d < time.Hour; d = d*11/10 + 1 {
		h := Histogram{}
		h.Observe(d)
		value := h.Millis(.99)
		require.InDelta(t, 1, value*1e6/float64(d), 0.02)
	}
	h := Histogram{}
	h.Observe(-5)
	require.Zero(t, h.Millis(.5))
}

func makeStats() *Stats {
	return NewStats(&Run{ID: "r", Devices: 2, Phases: []scenario.Period{
		{Name: "before", StartMS: 0, EndMS: 1000},
		{Name: "active", StartMS: 1000, EndMS: 121000, Measure: true},
	}}, []string{"a"})
}

func TestStats(t *testing.T) {
	a := makeStats()
	a.Check("online", true)
	a.Check("clock", true)
	a.Connection(Connection{Event: "up", MS: 1})
	a.Connection(Connection{Event: "down", MS: 2})
	a.Connection(Connection{Event: "up", MS: 10})
	a.Connection(Connection{Event: "up", MS: 11})
	a.Connection(Connection{Event: "down", MS: 1001, By: "sim"})
	a.Skipped()
	a.Scheduled(0, 500, 200, 0, 100, 0)
	a.Scheduled(1, 1500, 100, 99, 10, 10)
	a.Scheduled(1, 62000, 100, 101, 100, 100)
	a.Lag(0, 2*time.Second)
	a.Lag(1, 101*time.Millisecond)
	for range 99 {
		a.Lag(1, 100*time.Millisecond)
	}
	a.Command(0, Command{Result: "rate_limited"})
	a.Command(1, Command{Result: "ok"})
	d := NewDevice("d", "t", "p", 0, 1000, false)
	p := &Flight{
		Message: load.Message{Kind: load.Batch, Timestamp: 1, Properties: 3, Events: 2}, Sampled: true, Phase: 1,
		Outcome: Outcome{Result: "ok", Code: 200, SentMS: 1004, AckedMS: 1008, RepliedMS: 1010, Committed: true},
	}
	a.Complete(0, d, p)
	for _, code := range []int{6801, 6802} {
		p.Outcome.Code = code
		p.Outcome.Result = "reply_error"
		a.Complete(0, d, p)
		a.Unassigned(1, 0, code, 1200+int64(code), code == 6802)
	}
	a.Replayed()
	ra := a.Close()
	require.True(t, ra.Valid)
	require.Len(t, a.Samples, 1)
	require.Len(t, a.Anomalies, 2)
	require.Equal(t, int64(1), ra.Unassigned)
	require.Equal(t, int64(2), ra.Total.Code6801)
	require.Equal(t, int64(2), ra.Total.Code6802)
	require.Equal(t, int64(11), ra.LastUpMS)
	require.Equal(t, int64(8001), ra.Total.LastUnassigned6801)
	require.Equal(t, 1, ra.Connected)
	require.InDelta(t, 6, ra.Total.ReplyP99MS, .12)
	require.InDelta(t, 1.0/3, ra.Total.SuccessRate, 1e-8)
	b := makeStats()
	b.Connection(Connection{Event: "down", MS: 1100, By: "server"})
	b.Lag(1, time.Hour)
	b.Scheduled(1, 1200, 100, 98, 100, 102)
	b.Command(1, Command{Result: "rate_limited"})
	rb := b.Close()
	for _, check := range []string{"online", "clock", "schedule_lag", "downlink", "disconnects", "load"} {
		require.False(t, rb.Checks[check])
	}
	merged := Merge([]Report{ra, rb})
	require.False(t, merged.Valid)
	require.Equal(t, 4, merged.Devices)
	require.Equal(t, 197, merged.Minutes[0].Actual)
	require.Equal(t, int64(3), merged.Total.Acked)
	require.InDelta(t, ra.Total.ReplyP99MS, merged.Total.ReplyP99MS, 1e-8)
}

func TestSuccessByWriteTime(t *testing.T) {
	a := makeStats()
	d := NewDevice("d", "t", "p", 0, 121000, false)
	p := &Flight{Message: load.Message{Kind: load.Property, Timestamp: 950, Properties: 1, Seq: 1}, Outcome: Outcome{Code: 200, Committed: true, SentMS: 1000, RepliedMS: 1004, Result: "ok"}}
	a.Complete(0, d, p)
	p.Message.Kind = load.Reply
	p.Outcome.Code = 0
	a.Complete(0, d, p)
	p.Message.Kind = load.Property
	p.Outcome = Outcome{Code: 0x87, SentMS: 1010, Result: "rejected"}
	a.Complete(0, d, p)
	p.Outcome = Outcome{Code: 6801, Committed: true, SentMS: 999, RepliedMS: 2000, Result: "reply_error"}
	a.Complete(0, d, p)
	report := a.Close()
	require.Equal(t, int64(1), report.Groups[0].Sent)
	require.False(t, report.Groups[0].Measure)
	require.True(t, report.Groups[1].Measure)
	require.Zero(t, report.Total.Code6801)
	require.Equal(t, int64(3), report.Total.Sent)
	require.Equal(t, int64(6), Merge([]Report{report, report}).Total.Sent)
	require.Equal(t, int64(3), report.Groups[1].Sent)
	require.Equal(t, int64(2), report.Total.Acked)
	require.Equal(t, int64(1), report.Total.ReplyExpected)
	require.Equal(t, 1.0, report.Total.SuccessRate)
	require.Equal(t, int64(1010), report.Groups[1].LastError)
}
