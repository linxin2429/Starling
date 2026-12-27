package pipeline

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/linxin2429/Starling/test/load/scriptproxy"
)

func TestDecodePressureWindows(t *testing.T) {
	var samples decodePressure
	phase := period{"crash", 1000, 301000, true}
	event := scriptproxy.Event{Kind: "decode", TenantID: "e", Time: time.UnixMilli(3000), Duration: 501 * time.Millisecond, Count: 13}
	add := func(e scriptproxy.Event) { samples.observe(e, "e", phase, 2000, 4000) }
	add(event)
	require.Equal(t, decodePressure{1, 1, 1}, samples)
	bad := event
	bad.TenantID = "a"
	add(bad)
	bad = event
	bad.Kind = "killed"
	add(bad)
	bad = event
	bad.Time = time.UnixMilli(1100)
	add(bad)
	require.Equal(t, decodePressure{1, 1, 1}, samples)
	bad = event
	bad.Code = codes.Unavailable
	add(bad)
	bad = event
	bad.Count = 12
	add(bad)
	bad = event
	bad.Duration = 500 * time.Millisecond
	add(bad)
	require.Equal(t, decodePressure{4, 1, 1}, samples)
	event.Time = time.UnixMilli(4400)
	add(event)
	event.Time = time.UnixMilli(8800)
	add(event)
	require.Equal(t, decodePressure{5, 3, 1}, samples)
	r := testLayout(t, scriptAlloc).record()
	new(crashProxy).recordPressure(r, "e", phase)
	require.Zero(t, r.Metrics["proxy.e_decode_overlap"])
}

func TestCircuitLogBoundaries(t *testing.T) {
	start := time.Unix(1000, 0)
	open := func(d time.Duration) circuit { return circuit{Msg: "脚本版本熔断打开", Time: start.Add(d)} }
	events := []circuit{
		open(-time.Second),
		{Msg: "脚本熔断打开", Time: start.Add(time.Second)},
		{Msg: "脚本版本隔离解除", Time: start.Add(2 * time.Second)},
		open(4 * time.Second), open(3 * time.Second),
	}
	require.Equal(t, start.Add(3*time.Second), firstOpen(events, start))
	require.True(t, firstOpen(events[:3], start).IsZero())
	_, ok := resolves(events[1:])
	require.False(t, ok)
	closed, ok := resolves(events[1:3])
	require.True(t, ok)
	require.True(t, closed.IsZero())
}

func crashReport() report {
	r := report{Scenario: scriptAlloc, Groups: measured("crash", "b", "a")}
	r.Seconds = []scriptSecond{
		{groupResult: groupResult{Phase: "crash", Group: "a", Code6801: 1}, At: 11000},
		{groupResult: groupResult{Phase: "crash", Group: "b", OK: 1}, At: 13000, FirstReply: 72000},
	}
	for ms := int64(301000); ms < 311000; ms += 1000 {
		s := scriptSecond{At: ms, groupResult: groupResult{
			Phase: "recover", Group: "e", Sent: 1, Expected: 1, OK: 1, Reply: map[int]int64{735: 1},
		}}
		r.Seconds = append(r.Seconds, s)
	}
	return r
}

func TestCrashRequiresPostOpenSamples(t *testing.T) {
	j := monitorJob(t, scriptAlloc, monitor{})
	p := period{"crash", 1000, 301000, true}
	tl := timeline{Phases: []period{p, {"recover", 301000, 311000, true}}}
	r := crashReport()
	j.r.Events = map[string]int64{"proxy_start": 1050, "proxy_stop": 12000, "a_circuit_open": 10500}
	require.ErrorIs(t, j.crashSamples(tl, r, p), errInvalid)
	j.r.Metrics = map[string]float64{
		"proxy.kills_before_open": 1, "proxy.e_decode_overlap": 1, "crash.decode_over_500ms": 99,
	}
	require.ErrorIs(t, j.crashSamples(tl, r, p), errInvalid)
	j.r.Metrics["crash.decode_over_500ms"] = 100
	require.NoError(t, j.crashSamples(tl, r, p))
	r.Seconds[2].OK = 0
	require.ErrorIs(t, j.crashSamples(tl, r, p), errFailed)
	j.r.Events["e_circuit_closed"] = 301050
	require.NoError(t, j.crashSamples(tl, r, p))
	r.Seconds[1].FirstReply++
	require.ErrorIs(t, j.crashSamples(tl, r, p), errFailed)
	r.Seconds[1].FirstReply--
	r.Seconds[0].At = 10000
	require.ErrorIs(t, j.crashSamples(tl, r, p), errFailed)
	// 未归属的 6801 只有在熔断打开后到达才算数。
	r.Groups[1].Unmatched = 10500
	require.ErrorIs(t, j.crashSamples(tl, r, p), errFailed)
	r.Groups[1].Unmatched = 10501
	require.NoError(t, j.crashSamples(tl, r, p))
	// 停止注入后 60 秒内发送的 B 允许延迟应答，之后的不允许。
	r.Groups[0].LastSlow = 72000
	require.NoError(t, j.crashSamples(tl, r, p))
	r.Groups[0].LastSlow = 72001
	require.ErrorIs(t, j.crashSamples(tl, r, p), errFailed)
	r.Groups = nil
	require.ErrorIs(t, j.crashSamples(tl, r, p), errInvalid)
	j.r.Events["e_circuit_closed"] = 320000
	require.ErrorIs(t, j.crashSamples(tl, crashReport(), p), errInvalid)
}
