package ledger

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
)

func TestSecondsByFirstWrite(t *testing.T) {
	run := Run{Scenario: "p2-script-alloc", Phases: []scenario.Period{
		{Name: "before", StartMS: 127, EndMS: 1127, Measure: true},
		{Name: "crash", StartMS: 1127, EndMS: 3127, Measure: true},
	}}
	d := NewDevice("d", "t", "p", 127, 3127, false)
	s := NewStats(&run, []string{"a", "b"})
	post := func(group int, kind load.Kind, sent, replied int64, code int, committed bool) {
		out := Outcome{Result: "reply_error", SentMS: sent, RepliedMS: replied, Committed: committed, Code: code}
		if code == 200 {
			out.Result = "ok"
		}
		s.Complete(group, d, &Flight{Message: load.Message{Kind: kind}, Sampled: true, Outcome: out})
	}
	post(0, load.Property, 1126, 1127, 6801, true)
	post(0, load.Event, 1127, 1148, 6802, true)
	post(0, load.Batch, 1128, 0, 0, false)
	post(1, load.Property, 1900, 4127, 200, true)
	post(1, load.Property, 2126, 2150, 200, true)
	post(1, load.Property, 2127, 2130, 200, true)
	post(1, load.Reply, 1130, 0, 0, true)
	post(1, load.Property, 0, 0, 0, false)
	p := s.Close()
	require.Equal(t, 3, run.Samples)
	require.Len(t, p.Seconds, 6)
	require.Equal(t, int64(1), p.Seconds[0].Code6801)
	require.Equal(t, int64(2), p.Seconds[2].Sent)
	require.Equal(t, int64(1), p.Seconds[2].ReplyExpected)
	require.Equal(t, int64(1), p.Seconds[2].Code6802)
	b := &p.Seconds[3]
	require.Equal(t, "crash", b.Phase)
	require.Equal(t, "b", b.Group)
	require.Equal(t, int64(1127), b.StartMS)
	require.Equal(t, int64(3), b.Sent)
	require.Equal(t, int64(2), b.ReplyExpected)
	require.Equal(t, int64(2), b.OK)
	require.Equal(t, int64(2126), b.LastOK)
	require.Equal(t, int64(2150), b.FirstReply)
	require.InDelta(t, 2227, b.Reply.Millis(.99), 45)
	require.Equal(t, int64(1), p.Seconds[5].Sent)
	s = NewStats(&run, []string{"a", "b"})
	post(1, load.Property, 1500, 1503, 200, true)
	all := Merge([]Report{p, s.Close()})
	require.Len(t, all.Seconds, 6)
	require.Equal(t, int64(3), all.Seconds[3].OK)
	require.Equal(t, int64(1), all.Seconds[2].Code6802)
	require.Equal(t, int64(1), all.Seconds[0].Code6801)
	require.Equal(t, int64(1503), all.Seconds[3].FirstReply)
	require.Equal(t, int64(2126), all.Seconds[3].LastOK)
	require.Len(t, all.Seconds[3].Reply, 3)
	require.Len(t, b.Reply, 2)
	require.Empty(t, makeStats().Close().Seconds)
	run.Scenario = "p2-script-pool-down"
	require.Len(t, NewStats(&run, []string{"a", "b"}).Close().Seconds, 6)
}
