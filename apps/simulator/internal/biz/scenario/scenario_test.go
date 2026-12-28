package scenario

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const demo = `version: 1
name: demo
seed: 0
targets: [tcp://127.0.0.1:1883]
tenants: [a, b]
groups:
  - {name: main, profile: json4, count: 17}
  - {name: sub, profile: json4, count: 5, tenant: b, mqtt: "3.1.1", weight: 2}
connect: {rate: 10}
load: {rate: 4, mix: {event: 10, property: 90}}
downlink: {rate: 1, mix: {property_set: 100}}
phases: [{name: a, duration: 5m, measure: true}, {name: b, duration: 1m, load_ratio: 0}]
actions:
  - {type: disconnect, select: {group: main, ratio: 0.5}, at: a+2s, over: 5s, mode: reset, hold: {min: 1s, max: 10s}}
`

func TestAllSamples(t *testing.T) {
	paths, err := filepath.Glob("../../../../../configs/simulator/*.yaml")
	require.NoError(t, err)
	require.Len(t, paths, 15)
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			s, err := Read(path)
			require.NoError(t, err)
			require.Equal(t, s.Name+".yaml", filepath.Base(path))
			require.Len(t, s.Digest, 64)
			accounts := map[string]string{"load_a": "p", "load_b": "q", "demo": "p", "a": "p", "b": "p", "e": "p", "c": "q", "d": "q"}
			for _, letter := range "cdefghij" {
				accounts["load_"+string(letter)] = "p"
			}
			require.NoError(t, s.CheckAccess(accounts, false))
			if s.Name == "p2-baseline" {
				require.Equal(t, 100000, s.Count())
				require.Equal(t, 10000, s.Load.Rate)
				require.Equal(t, 30*time.Minute, s.Phases[1].Duration)
			}
			if s.Name == "p2-script-medium" {
				require.True(t, s.NeedsCalibration())
			}
		})
	}
	_, err = Read("missing")
	require.Error(t, err)
}

func TestTimeline(t *testing.T) {
	s, err := Parse([]byte(demo))
	require.NoError(t, err)
	require.Equal(t, time.Minute, s.Connect.Margin)
	require.Equal(t, 10*time.Minute, s.Downlink.TTL)
	require.Equal(t, 5*time.Second, s.Downlink.SyncTimeout)
	require.Equal(t, 1, *s.Groups[0].Weight)
	require.Equal(t, "secret", s.Groups[0].Auth)
	require.Equal(t, "5", s.Groups[0].MQTT)
	require.Equal(t, "buffer", s.Load.Offline)
	require.False(t, s.NeedsCalibration())
	require.Equal(t, Batch{3, 2}, s.Load.Batch)
	now := time.Unix(0, 0)
	require.Equal(t, []Period{{"a", 63000, 363000, true}, {"b", 363000, 423000, false}}, s.Timeline(now))
	require.Equal(t, []Demand{{Key{"a", "json4", "secret"}, "json4", 9}, {Key{"b", "json4", "secret"}, "json4", 13}}, s.Demands())
	single := slices.Collect(s.Devices(Shard{0, 1}))
	require.Len(t, single, 22)
	require.Equal(t, time.UnixMilli(2100), s.ConnectAt(now, single[21]))
	for n := 1; n <= 25; n++ {
		found := make([]Device, len(single))
		for i := range n {
			shard, e := ParseShard(fmt.Sprintf("%d/%d", i, n))
			require.NoError(t, e)
			require.Equal(t, fmt.Sprintf("%d/%d", i, n), shard.String())
			for d := range s.Devices(shard) {
				require.Equal(t, i, d.Index%n)
				found[d.Number] = d
			}
		}
		require.Equal(t, single, found)
	}
	for d := range s.Devices(Shard{0, 1}) {
		require.Zero(t, d.Number)
		break
	}
	for _, p := range []string{"x", "-1/2", "1/1", "0/0", "3/2", "0/a", "2/3/4"} {
		_, err = ParseShard(p)
		require.Error(t, err)
	}
	shard := Shard{0, 2}
	require.Error(t, shard.Check(now, time.Time{}, "x"))
	require.Error(t, shard.Check(now, now.Add(time.Minute), ""))
	require.Error(t, shard.Check(now, now, "x"))
	require.Error(t, shard.Check(now, now.Add(time.Minute), "bad/path"))
	require.NoError(t, shard.Check(now, now.Add(time.Minute), "s-1"))
}

func TestActions(t *testing.T) {
	const next = "  - {type: disconnect, select: {group: main}, at: a+%s, over: 0s, mode: mute, hold: 1s}\n"
	s, err := Parse([]byte(demo + fmt.Sprintf(next, "130s")))
	require.NoError(t, err)
	a := &s.Actions[0]
	offsets := map[time.Duration]bool{}
	for i := range s.Groups[0].Count {
		at := a.AtDevice(i)
		if at < 0 {
			continue
		}
		require.GreaterOrEqual(t, at, 2*time.Second)
		require.Less(t, at, 7*time.Second)
		offsets[at] = true
		d := a.Hold.Draw(*s.Seed, i)
		require.GreaterOrEqual(t, d, time.Second)
		require.Less(t, d, 10*time.Second)
		require.Equal(t, d, a.Hold.Draw(*s.Seed, i))
	}
	require.Len(t, offsets, 9)
	require.Equal(t, time.Second, s.Actions[1].Hold.Draw(*s.Seed, 0))
	for _, when := range []string{"0s", "121s", "125s"} {
		_, err = Parse([]byte(demo + fmt.Sprintf(next, when)))
		require.Error(t, err, when)
	}
	_, err = Parse([]byte(strings.ReplaceAll(demo, "ratio: 0.5", "ratio: 0") + fmt.Sprintf(next, "3s")))
	require.NoError(t, err)
}

func TestDebounceDisconnectsBeforeCheck(t *testing.T) {
	s, err := Read("../../../../../configs/simulator/p2-debounce-kill.yaml")
	require.NoError(t, err)
	steady := s.Phases[0].Duration
	// test/load 在稳态第 63 秒注入故障，终止 scheduler 时最早在 82 秒后核对。核对前 10 秒内不能有连接变化。
	fault := steady + 63*time.Second
	settled := fault + 72*time.Second
	// 平台在最后一条报文之后 90 秒断开静默的设备，最后一条最多早于静默一个预热发送间隔。
	interval := time.Duration(float64(s.Count()) / (float64(s.Load.Rate) * *s.Phases[0].LoadRatio) * float64(time.Second))
	pending := map[string]bool{}
	for i := range s.Actions {
		a := &s.Actions[i]
		first, last := a.Offset, a.Offset+a.Over
		if a.Mode == "mute" {
			require.LessOrEqual(t, last, steady)
			first, last = first-interval+90*time.Second, last+90*time.Second
		}
		require.Less(t, last+a.Hold.Max, settled, a.Select.Group)
		pending[a.Mode] = pending[a.Mode] || first < fault && last > fault-5*time.Second
	}
	require.Equal(t, map[string]bool{"graceful": true, "reset": true, "mute": true}, pending)
}

func TestInvalid(t *testing.T) {
	for _, item := range [][2]string{
		{"version: 1", "version: 2"},
		{"name: demo", "name: xx@"},
		{"seed: 0", ""},
		{"targets: [tcp://127.0.0.1:1883]", "targets: []"},
		{"tcp://127.0.0.1:1883", "ws://a:80/wrong"},
		{"tcp://127.0.0.1:1883", "http://a:80"},
		{"tcp://127.0.0.1:1883", "tls://h:0"},
		{"tcp://127.0.0.1:1883", "ws://u:p@h:1"},
		{"[a, b]", "[b,b]"},
		{"[a, b]", "[a_,b]"},
		{"tenant: b", "tenant: c"},
		{"name: sub", "name: main"},
		{"json4", "x"},
		{"profile: json4", "auth: none, profile: json4"},
		{"count: 17", "count: 0"},
		{"count: 17", "count: 17, auth: x509"},
		{"weight: 2", "weight: 11"},
		{"weight: 2", "weight: 0"},
		{"weight: 2", "weight: 1, on_connection_lost: {stay_offline_ratio: -0.1}"},
		{"3.1.1", "4.0"},
		{"rate: 10", "rate: 0"},
		{"rate: 10", "rate: 1, margin: -1s"},
		{"rate: 4", "rate: -1"},
		{"rate: 4", "rate: 4, ext_ratio: 1.2"},
		{"rate: 4", "rate: 4, offline: bad"},
		{"rate: 4", "rate: 4, batch: {time_groups: 256}"},
		{"property: 90", "property: 89"},
		{"event: 10", "event: -1"},
		{"property_set: 100", "property_set: 50"},
		{"downlink: {", "downlink: {ttl: 9s, "},
		{"downlink: {", "downlink: {sync_timeout: 31s, "},
		{"duration: 5m", "duration: 0s"},
		{"name: b", "name: a"},
		{"load_ratio: 0", "load_ratio: 2"},
		{"a+2s", "x+1s"},
		{"a+2s", "a+299s"},
		{"a+2s", "a+x"},
		{"mode: reset", "mode: x"},
		{"group: main", "group: x"},
		{"ratio: 0.5", "ratio: -1"},
		{"type: disconnect", "type: missing"},
		{"{min: 1s, max: 10s}", "{min: 2s, max: 1s}"},
		{"{min: 1s, max: 10s}", "bad"},
		{"{min: 1s, max: 10s}", "{min: 1s}"},
		{"{min: 1s, max: 10s}", "{min: 1s, surprise: 1s}"},
		{"{min: 1s, max: 10s}", "[1s]"},
		{"count: 17", "count: 17, unknown: false"},
		{"count: 17", "count: 17, count: 2"},
		{"type: disconnect", "type: load_scale, factor: 12, duration: 1m"},
		{"type: disconnect", "type: resend, duration: 0s"},
		{"type: disconnect", "type: raw_fault, fault: loop, probability: 1, duration: 1m"},
	} {
		src := strings.Replace(demo, item[0], item[1], 1)
		require.NotEqual(t, demo, src)
		_, err := Parse([]byte(src))
		require.Error(t, err, item)
	}
	for _, src := range []string{demo + "---\n{}", demo + "extra_key: true\n", demo + "script_pools: {same: [[a, x]]}\n", demo + "script_pools: {same: [[a]]}\n", strings.Repeat("x", maxFile+1)} {
		_, err := Parse([]byte(src))
		require.Error(t, err)
	}
}

func TestBusyAndRequirements(t *testing.T) {
	source := strings.Replace(demo, "profile: json4", "profile: raw4", 1)
	source, _, _ = strings.Cut(source, "actions:")
	source += `script_pools: {different: [[a,b]]}
actions:
 - {type: raw_fault, at: a, select: {group: main}, fault: busy, probability: 1, duration: 1m}
`
	s, err := Parse([]byte(source))
	require.NoError(t, err)
	require.True(t, s.NeedsCalibration())
	require.Equal(t, 40*time.Millisecond, s.Actions[0].DecodeCost)
	require.Error(t, s.CheckAccess(map[string]string{"a": "one"}, false))
	require.Error(t, s.CheckAccess(map[string]string{"a": "one", "b": "one"}, false))
	s.Targets = []string{"tcp://other-host:1883"}
	require.Error(t, s.CheckAccess(map[string]string{"a": "one", "b": "two"}, false))
	require.NoError(t, s.CheckAccess(map[string]string{"a": "one", "b": "two"}, true))
	for _, spec := range []string{"bad", "busy, decode_cost: 90us", "busy, encode_cost: 100ms", "busy, frame_bytes: 20", "busy, frame_bytes: 204801", "native, frame_bytes: 200", "busy, probability: 2"} {
		_, err = Parse([]byte(strings.Replace(source, "busy", spec, 1)))
		require.Error(t, err)
	}
	_, err = Parse([]byte(strings.Replace(source, "raw_fault", "resend", 1)))
	require.Error(t, err)
}

func FuzzScenario(f *testing.F) {
	f.Add([]byte(demo))
	f.Add([]byte(samplingConfig))
	f.Add([]byte("seed: 1"))
	f.Add([]byte("actions: [{hold: never}]"))
	f.Fuzz(func(t *testing.T, data []byte) {
		s, err := Parse(data)
		if err != nil {
			return
		}
		require.NotEmpty(t, s.Timeline(time.Unix(0, 0)))
		require.Positive(t, s.Count())
		for d := range s.Devices(Shard{0, 1}) {
			require.NotEmpty(t, d.Product)
			break
		}
		for i := range s.Actions {
			s.Actions[i].AtDevice(0)
		}
	})
}
