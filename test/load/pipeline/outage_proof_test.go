package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
)

func validEvidence() (writerEvidence, period, time.Time) {
	start := time.Unix(1000, 0).UTC()
	open := start.Add(10 * time.Second)
	resume := start.Add(30 * time.Minute)
	end := resume.Add(15 * time.Minute)
	states := func(at time.Time, n uint64) writerSnapshot {
		out := writerSnapshot{}
		for name, streams := range writerSubjects() {
			for _, s := range streams {
				out[s+"/"+name] = writerState{At: at, Created: start.Add(-time.Hour), Delivered: n, AckFloor: n}
			}
		}
		return out
	}
	p := writerEvidence{
		ID: "run", Opened: []time.Time{open.Add(-time.Second), open},
		Initial: states(start.Add(-5*time.Second), 4), Opening: states(open, 10),
		Paused: states(open.Add(time.Second), 10), Frozen: states(resume, 10), Final: states(end, 15),
		Oldest: map[string]uint64{},
	}
	for _, stream := range mq.TraceStreamNames(partitions) {
		p.Oldest[stream] = 30
	}
	p.Since = start.Add(-time.Second)
	p.Until = end
	p.Subjects = writerSubscriptionCount()
	p.NAK = []writerDelivery{
		{"EVENTS_0", tdWriter, 8, 8, 1, open.Add(-time.Second)},
		{"EVENTS_0", cmdWriter, 8, 8, 1, open.Add(100 * time.Millisecond)},
		{"TRACE_2", traceWriter, 8, 8, 1, open},
	}
	p.ACK = []writerDelivery{
		{"EVENTS_0", cmdWriter, 8, 12, 2, resume.Add(time.Second)},
		{"EVENTS_0", tdWriter, 8, 11, 2, resume.Add(time.Second)},
	}
	p.Evictions = []traceEviction{{writerDelivery: p.NAK[2], Reason: traceUnacked}}
	return p, period{"outage", start.UnixMilli(), end.UnixMilli(), true}, resume
}

func TestWriterProofPairs(t *testing.T) {
	p, win, resume := validEvidence()
	got, err := p.check(win, resume)
	require.NoError(t, err)
	require.Equal(t, retryCount{NAK: 1, ACK: 1}, got[tdWriter])
	require.Equal(t, retryCount{NAK: 1, ACK: 1}, got[cmdWriter])
	require.Equal(t, retryCount{NAK: 1, Evicted: 1}, got[traceWriter])
	require.Equal(t, retryCount{}, got[tslWriter])
	for _, tc := range []struct {
		name  string
		alter func(*writerEvidence)
	}{
		{"nak-before-freeze", func(p *writerEvidence) { p.NAK[0].Time = p.Initial["EVENTS_0/"+tdWriter].At }},
		{"nak-during-pause", func(p *writerEvidence) { p.NAK[0].Time = resume.Add(-time.Second) }},
		{"nak-not-first", func(p *writerEvidence) { p.NAK[0].Attempts = 2 }},
		{"nak-after-opening-seq", func(p *writerEvidence) { p.NAK[1].Delivered = 11 }},
		{"nak-repeated", func(p *writerEvidence) { p.NAK = append(p.NAK, p.NAK[0]) }},
		{"nak-bound", func(p *writerEvidence) { p.NAK = make([]writerDelivery, maxWriterNAK+1) }},
		{"missing-ack", func(p *writerEvidence) { p.ACK = p.ACK[:1] }},
		{"missing-nak", func(p *writerEvidence) { p.NAK = p.NAK[1:] }},
		{"wrong-stream", func(p *writerEvidence) { p.ACK[1].Stream = "EVENTS_1" }},
		{"wrong-durable", func(p *writerEvidence) { p.ACK[1].Consumer = cmdWriter }},
		{"extra-ack", func(p *writerEvidence) { p.ACK = append(p.ACK, p.ACK[0]) }},
		{"second-before-resume", func(p *writerEvidence) { p.ACK[0].Time = resume.Add(-time.Second) }},
		{"held-until-resume", func(p *writerEvidence) { p.ACK[0].Delivered = 10 }},
		{"third-attempt", func(p *writerEvidence) { p.ACK[1].Attempts = 3 }},
		{"after-deadline", func(p *writerEvidence) { p.ACK[0].Time = resume.Add(16 * time.Minute) }},
		{"missing-floor", func(p *writerEvidence) { p.NAK[0].Sequence = 20; p.ACK[1].Sequence = 20 }},
		{"missing-eviction", func(p *writerEvidence) { p.Evictions = nil }},
		{"different-eviction", func(p *writerEvidence) { p.Evictions[0].Delivered++ }},
		{"not-evicted", func(p *writerEvidence) { p.Oldest["TRACE_2"] = p.NAK[2].Sequence }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, win, resume := validEvidence()
			tc.alter(&p)
			_, err := p.check(win, resume)
			require.ErrorIs(t, err, errFailed)
		})
	}
}

func TestWriterInvalidSnapshot(t *testing.T) {
	const key = "EVENTS_1/" + cmdWriter
	for _, tc := range []struct {
		name  string
		alter func(*writerEvidence)
		want  error
	}{
		{"incomplete-watch", func(p *writerEvidence) { p.Subjects-- }, errInvalid},
		{"watch-lost", func(p *writerEvidence) { p.Until = p.Until.Add(-time.Second) }, errInvalid},
		{"one-writer", func(p *writerEvidence) { p.Opened = p.Opened[:1] }, errInvalid},
		{"late-open", func(p *writerEvidence) { p.Opened[1] = p.Opened[1].Add(time.Minute) }, errInvalid},
		{"missing-domain", func(p *writerEvidence) { delete(p.Initial, mq.StreamDomain+"/"+tslWriter) }, errInvalid},
		{"trace-gap", func(p *writerEvidence) { delete(p.Oldest, "TRACE_5") }, errInvalid},
		{"recreated", func(p *writerEvidence) { v := p.Frozen[key]; v.Created = v.At; p.Frozen[key] = v }, errInvalid},
		{"open-gap", func(p *writerEvidence) { v := p.Opening[key]; v.At = v.At.Add(3 * time.Second); p.Opening[key] = v }, errInvalid},
		{"end-gap", func(p *writerEvidence) { v := p.Final[key]; v.At = v.At.Add(-time.Second); p.Final[key] = v }, errInvalid},
		{"still-waiting", func(p *writerEvidence) { v := p.Frozen[key]; v.Waiting++; p.Frozen[key] = v }, errFailed},
		{"redelivery-pending", func(p *writerEvidence) { v := p.Paused[key]; v.Redelivered++; p.Paused[key] = v }, errFailed},
		{"reset", func(p *writerEvidence) { v := p.Final[key]; v.Delivered = 1; p.Final[key] = v }, errInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, win, resume := validEvidence()
			tc.alter(&p)
			_, err := p.check(win, resume)
			require.ErrorIs(t, err, tc.want)
		})
	}
	p, _, _ := validEvidence()
	waiting := writerSnapshot{key: p.Opening[key]}
	v := waiting[key]
	v.Waiting = 1
	waiting[key] = v
	require.NoError(t, p.capturePause([]writerSnapshot{waiting, p.Paused}))
	require.ErrorIs(t, p.capturePause([]writerSnapshot{p.Paused, p.Final}), errFailed)
	p.Opened = nil
	require.ErrorIs(t, p.capturePause(nil), errInvalid)
}

func TestWriterRejectsInvalidObservations(t *testing.T) {
	for _, subject := range []string{
		"$JS.ACK.broken", "$JS.ACK.EVENTS_0." + tdWriter + ".2.0.1.123.0",
		"$JS.ACK.EVENTS_0." + tdWriter + ".3.1.2.123.0", "$JS.ACK.EVENTS_0." + tdWriter + ".2.1.2.123.0", advisory + "MSG_NAKED.EVENTS_0." + tdWriter,
	} {
		w := writerMonitor{clk: clock.Real()}
		w.capture(&nats.Msg{Subject: subject, Data: []byte("-NAK")})
		require.Error(t, w.err, subject)
	}
	payload, err := json.Marshal(writerDelivery{Stream: "EVENTS_0", Consumer: tdWriter, Sequence: 1, Delivered: 2, Attempts: 2, Time: clock.Real().Now()})
	require.NoError(t, err)
	w := writerMonitor{clk: clock.Real()}
	w.capture(&nats.Msg{Subject: advisory + "MSG_NAKED.EVENTS_0." + tdWriter, Data: payload})
	require.ErrorIs(t, w.err, errFailed)
}

func TestWriterRequiresOpening(t *testing.T) {
	e, m := virtualFault(t, outage)
	now := e.clk.Now()
	until := now.Add(time.Minute)
	logline := fmt.Sprintf(`{"time":%q,"msg":"写入依赖熔断状态变化","dependency":"tdengine","state":2}`, now.Format(time.RFC3339Nano))
	for _, line := range []string{"", logline + logline, strings.Replace(logline, "tdengine", "valkey", 1), logline + "\n" + logline} {
		_, err := openingTime([]byte(line), now, until)
		require.Error(t, err)
	}
	_, err := e.containers.writerOpenings(t.Context(), now, until)
	require.ErrorIs(t, err, errInvalid, "缺少另一个 data-writer")
	e.containers.run = func(context.Context, ...string) ([]byte, error) { return []byte("bad-id\nother"), nil }
	_, err = e.containers.writerOpenings(t.Context(), now, until)
	require.ErrorIs(t, err, errInvalid)
	e.containers.run = m.engine
	err = e.containers.outage(t.Context(), e.r, func(context.Context, time.Time) error { return errors.New("fail") })
	require.ErrorContains(t, err, "fail")
	require.Contains(t, strings.Join(m.commands, "\n"), "kill -CONT")
	e.l.Name = smoke
	_, err = e.containers.writerOpenings(t.Context(), now, until)
	require.ErrorIs(t, err, errInvalid)
}
