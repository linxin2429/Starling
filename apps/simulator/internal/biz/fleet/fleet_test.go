package fleet

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/dispatch"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/provision"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/pkg/clock"
)

const single = `version: 1
name: test
seed: 1
tenants: [a]
targets: ["tcp://127.0.0.1:1883"]
groups: [{name: g, count: 1, profile: json4}]
connect: {rate: 100, margin: 1s}
load: {rate: 10, mix: {property: 100}}
downlink: {rate: 1, mix: {property_set: 100}}
phases: [{name: run, duration: 20s, measure: true}]
actions:
 - {type: disconnect, at: run+10s, mode: reset, hold: never, select: {group: g}}
`

type sample struct {
	Metrics
	mu                                                sync.Mutex
	slot                                              *Slot
	clk                                               clock.Clock
	events                                            []ledger.Connection
	drops                                             chan string
	runs, posts                                       int
	failStart, busy, failMute, lose, slow, failSubmit bool
}

func (*sample) Connect(string, string)        {}
func (*sample) Online(string, int)            {}
func (*sample) Disconnect(string, string)     {}
func (*sample) Uplink(string, string, string) {}
func (*sample) Lag(time.Duration)             {}
func (*sample) Resend(string, int)            {}
func (*sample) Reply(string, time.Duration)   {}
func (*sample) Command(string, string)        {}

func (p *sample) Run(ctx context.Context) error {
	p.runs++
	if p.failStart {
		p.slot.Failed("rejected")
		p.slot.Disconnected(ledger.Connection{By: "server", MS: p.slot.ClockMS()}, p.slot.ClockMS())
		<-ctx.Done()
		return ctx.Err()
	}
	accepted := p.slot.ClockMS()
	p.slot.Connected("test", accepted)
	if p.lose {
		<-p.clk.After(4 * time.Second)
		p.slot.Disconnected(ledger.Connection{MS: p.slot.ClockMS(), By: "network"}, accepted)
		<-ctx.Done()
		return ctx.Err()
	}
	select {
	case <-ctx.Done():
	case mode := <-p.drops:
		if mode == "mute" {
			<-p.clk.After(time.Second)
		}
	}
	p.slot.Disconnected(ledger.Connection{MS: p.slot.ClockMS(), By: "network", ClosedBy: "server"}, accepted)
	return ctx.Err()
}

func (p *sample) Submit(_ context.Context, phase int, m load.Message, sampled bool) error {
	p.posts++
	if p.failSubmit {
		return errors.New("full")
	}
	if p.slow {
		<-p.clk.After(150 * time.Millisecond)
	}
	if m.PlannedMS != 0 {
		id := "probe-" + strconv.FormatInt(m.Seq, 36)
		p.slot.Book.Enqueued(m, id)
		ms := p.slot.ClockMS()
		p.slot.Complete(&ledger.Flight{Phase: phase, Message: m, Sampled: sampled, Outcome: ledger.Outcome{
			ID: id, Committed: true, Result: "ok", Code: 200, SentMS: ms, AckedMS: ms + 1, RepliedMS: ms + 2,
		}})
		return nil
	}
	p.slot.Complete(&ledger.Flight{Phase: phase, Message: m, Outcome: ledger.Outcome{
		Committed: true, Result: "ok", Code: 200,
		SentMS: m.Timestamp, RepliedMS: m.Timestamp + 1,
	}})
	return nil
}
func (p *sample) Reset() error { p.drops <- "reset"; return nil }
func (p *sample) Mute() bool {
	if p.failMute {
		return false
	}
	p.drops <- "mute"
	return true
}
func (p *sample) Pending() bool                                         { return p.busy }
func (*sample) Wait()                                                   {}
func (*sample) Send(context.Context, dispatch.Request) (string, string) { return "id", "ok" }
func (p *sample) ChangeTime(context.Context, string, string) (int64, error) {
	return p.slot.accepted.Load(), nil
}

func (p *sample) setup() Setup {
	p.drops = make(chan string, 1)
	p.clk = clock.Real()
	return Setup{
		API: p, Metrics: p, Clock: p.clk, Factory: func(s *Slot) (Driver, error) { p.slot = s; return p, nil },
		Connection: func(e ledger.Connection) { p.mu.Lock(); p.events = append(p.events, e); p.mu.Unlock() },
	}
}

func create(t *testing.T, body string) *Runner {
	t.Helper()
	sc, err := scenario.Parse([]byte(body))
	require.NoError(t, err)
	c := &provision.Catalog{Devices: map[string][]provision.Credential{}}
	for _, d := range sc.Demands() {
		p := provision.Product{Key: d.Key, ProductID: "p", TenantID: d.Tenant, Profile: d.Profile}
		c.Meta.Products = append(c.Meta.Products, p)
		for i := range d.Count {
			c.Devices["p"] = append(c.Devices["p"], provision.Credential{DeviceID: strconv.Itoa(i)})
		}
	}
	params := Params{Shard: scenario.Shard{Count: 1}, Start: clock.Real().Now()}
	r, err := New(sc, c, params)
	require.NoError(t, err)
	return r
}

func TestBreakAndResume(t *testing.T) {
	for _, tc := range []struct {
		mode, hold, offline string
		want, runs          int
	}{
		{"reset", "never", "buffer", 100, 1},
		{"graceful", "never", "buffer", 100, 1},
		{"mute", "never", "buffer", 100, 1},
		{"mute", "2s", "buffer", 190, 2},
		{"reset", "2s", "buffer", 200, 2},
		{"graceful", "2s", "skip", 180, 2},
	} {
		t.Run(tc.mode+tc.hold, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				spec := strings.NewReplacer("reset", tc.mode, "never", tc.hold, "load: {", "load: {offline: "+tc.offline+", ").Replace(single)
				r := create(t, spec)
				var p sample
				require.NoError(t, r.Execute(t.Context(), p.setup()))
				report := r.Stats.Close()
				require.True(t, report.Valid)
				require.Equal(t, tc.runs, p.runs)
				require.InDelta(t, tc.want, p.posts, 1)
				require.Equal(t, p.posts, int(report.Total.Sent))
				require.Len(t, p.events, tc.runs+1)
				require.Equal(t, tc.mode, p.events[1].Mode)
				require.Equal(t, tc.hold == "never", p.events[1].Final)
				require.Equal(t, "sim", p.events[1].By)
				if tc.mode == "mute" {
					require.Equal(t, "server", p.events[1].ClosedBy)
				}
				require.Len(t, r.Stats.Commands, 20)
			})
		})
	}
}

func TestSampledFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		body := `version: 1
name: sample
seed: 57
tenants: [a]
targets: [tcp://127.0.0.1:1883]
groups: [{name: g, count: 1, profile: json2}]
connect: {rate: 1, margin: 1s}
load: {mix: {property: 100}}
phases:
  - {name: before, duration: 20s, load_ratio: 0.5}
  - {name: run, duration: 40s, measure: true}
  - {name: drain, duration: 5s, load_ratio: 0}
`
		r := create(t, body)
		p := &sample{}
		require.NoError(t, r.Execute(t.Context(), p.setup()))
		report := r.Stats.Close()
		require.True(t, report.Valid)
		require.True(t, r.Manifest.ValidClock())
		require.Len(t, r.Manifest.Clock, 4)
		require.Len(t, r.Manifest.Products[0].Slots, 1)
		require.Equal(t, int64(4), report.Total.OK)
		require.Equal(t, 5, p.posts)
		require.Len(t, r.Books[0].Uplinks[0].SentMS, 5)
		require.Len(t, r.Stats.Samples, 1)
		require.Equal(t, "probe-1", r.Stats.Samples[0].ID)
		require.Equal(t, r.Stats.Samples[0].SentMS-100, r.Stats.Samples[0].PropertyTimes[0])
		_, err := New(r.sc, &provision.Catalog{}, Params{Shard: scenario.Shard{Count: 1}, Start: clock.Real().Now()})
		require.Error(t, err)
	})
}

func TestManifestExt(t *testing.T) {
	for _, tc := range []struct {
		profile, ratio string
		want           bool
	}{
		{"json32", "0.01", true},
		{"json32", "0", false},
		{"json4", "0.01", false},
	} {
		r := create(t, strings.NewReplacer("json4", tc.profile, "load: {", "load: {ext_ratio: "+tc.ratio+", ").Replace(single))
		require.Equal(t, tc.want, r.Manifest.Products[0].NeedsExt)
		require.Equal(t, tc.want, len(r.Books[0].Uplinks) == 3)
	}
}

func TestFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, p := range []*sample{{failStart: true}, {failSubmit: true}, {slow: true}} {
			r := create(t, single)
			require.NoError(t, r.Execute(t.Context(), p.setup()))
			require.False(t, r.Stats.Close().Valid)
		}
		p := &sample{lose: true}
		r := create(t, single)
		r.sc.Groups[0].Lost.StayOfflineRatio = 1
		require.NoError(t, r.Execute(t.Context(), p.setup()))
		require.True(t, p.events[1].Final)
		require.InDelta(t, 20, p.posts, 1)
		require.False(t, r.Stats.Close().Valid)
		require.Zero(t, p.slot.Phase())
		p.slot.Replied()
		p.slot.ReplayFailed()
		p.slot.Replayed(load.Message{})
		p.slot.Unassigned(6802, true)
	})
}

func TestMissedMute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, p := range []*sample{{busy: true}, {failMute: true}} {
			r := create(t, strings.NewReplacer("reset", "mute", "20s", "45s").Replace(single))
			require.NoError(t, r.Execute(t.Context(), p.setup()))
			require.Equal(t, 1, r.Stats.Close().MuteSkipped)
		}
	})
}

func TestCancellation(t *testing.T) {
	r := create(t, single)
	params := Params{Shard: scenario.Shard{Index: 1, Count: 2}, Start: clock.Real().Now()}
	_, err := New(r.sc, &provision.Catalog{}, params)
	require.Error(t, err)
	params.Shard = scenario.Shard{Count: 1}
	_, err = New(r.sc, &provision.Catalog{}, params)
	require.Error(t, err)
	var p sample
	setup := p.setup()
	setup.Factory = func(*Slot) (Driver, error) { return nil, errors.New("broken") }
	require.ErrorContains(t, r.Execute(t.Context(), setup), "broken")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, r.Execute(ctx, p.setup()), context.Canceled)
	require.ErrorIs(t, until(ctx, clock.Real(), clock.Real().Now().Add(time.Hour)), context.Canceled)
}
