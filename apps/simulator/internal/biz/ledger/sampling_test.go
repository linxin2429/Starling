package ledger

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
)

func TestSampleOutOfOrder(t *testing.T) {
	d := NewDevice("d", "t", "p", 0, 121000, false)
	s := makeStats()
	s.run.Sampling = &scenario.Sampling{}
	s.Check("online", true)
	s.Check("clock", true)
	s.Scheduled(1, 1000, 1, 1, 0, 0)
	s.Lag(1, time.Millisecond)
	early := load.Message{Kind: load.Property, PlannedMS: 900, Timestamp: 800, Seq: 1, Properties: 1}
	steady := load.Message{Kind: load.Property, PlannedMS: 1100, Timestamp: 1000, Seq: 2, Properties: 1}
	d.Enqueued(early, "x-1")
	d.Enqueued(steady, "x-2")
	s.Complete(0, d, &Flight{Phase: 1, Message: steady, Outcome: Outcome{
		SentMS: 1101, AckedMS: 1110, RepliedMS: 1120, Result: "ok", Committed: true, Code: 200,
	}})
	s.Complete(0, d, &Flight{Phase: 0, Message: early, Sampled: true, Outcome: Outcome{
		SentMS: 1001, AckedMS: 1200, RepliedMS: 1220, Result: "ok", Committed: true, Code: 200,
	}})
	require.True(t, d.Valid())
	require.Equal(t, []int64{1001, 1101}, d.Uplinks[0].SentMS)
	require.Equal(t, []int64{1220, 1120}, d.Uplinks[0].RepliedMS)
	report := s.Close()
	require.True(t, report.Valid)
	require.Equal(t, int64(1), report.Groups[0].Sent)
	require.Equal(t, int64(1), report.Groups[1].Sent)
	require.Equal(t, 1, report.Minutes[0].Actual)
}

func TestInvalidSample(t *testing.T) {
	m := load.Message{Kind: load.Property, PlannedMS: 500, Timestamp: 400, Properties: 1, Seq: 1}
	for name, alter := range map[string]func(*Outcome){
		"early":    func(o *Outcome) { o.SentMS = 499 },
		"reply":    func(o *Outcome) { o.RepliedMS = 0 },
		"puback":   func(o *Outcome) { o.AckedMS = 0 },
		"error":    func(o *Outcome) { o.Code = 500 },
		"abandon":  func(o *Outcome) { o.Committed = false },
		"repeated": func(*Outcome) {},
	} {
		t.Run(name, func(t *testing.T) {
			d := NewDevice("d", "t", "p", 0, 5000, false)
			o := Outcome{SentMS: 500, AckedMS: 501, RepliedMS: 502, Result: "ok", Committed: true, Code: 200}
			alter(&o)
			d.Finish(m, o)
			if name == "repeated" {
				require.True(t, d.Valid())
				d.Finish(m, o)
			}
			require.False(t, d.Valid())
		})
	}
}

func TestSampleClockContinuity(t *testing.T) {
	run := Run{Phases: []scenario.Period{{StartMS: 2000}}, EndMS: 121000}
	run.Clock = []ClockObservation{{AtMS: 1000}, {AtMS: 61000, ElapsedMS: 60000}, {AtMS: 121010, ElapsedMS: 120000}}
	require.True(t, run.ValidClock())
	run.Clock[2].AtMS++
	require.False(t, run.ValidClock())
	run.Clock[2].AtMS--
	run.Clock[1].ElapsedMS++
	require.False(t, run.ValidClock())
	run.Clock[1].ElapsedMS--
	run.Clock[0].AtMS = 3000
	require.False(t, run.ValidClock())
}
