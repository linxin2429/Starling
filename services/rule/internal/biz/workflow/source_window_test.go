package workflow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

var errDown = errors.New("依赖故障")

// sourceStub 提供来源核对、状态与 device 的应答，并记录调用次序。
type sourceStub struct {
	testStore
	Coverage
	Remote
	check     SourceCheck
	down      error
	offline   bool
	unknown   error
	requested SourceWindow
	span      OfflineSpan
	calls     []string
	retried   []SourceCheck
	delays    []time.Duration
}

func (s *sourceStub) VerifyWindow(_ context.Context, q SourceWindow) (SourceCheck, error) {
	s.requested, s.calls = q, append(s.calls, "position")
	return s.check, s.down
}

func (s *sourceStub) RetryWindow(_ context.Context, _ Wake, check SourceCheck, delay time.Duration) error {
	s.retried, s.delays = append(s.retried, check), append(s.delays, delay)
	return nil
}

func (s *sourceStub) LoadState(context.Context, ruleengine.StateKey, time.Time, [32]byte) (Checkpoint, error) {
	s.calls = append(s.calls, "state")
	return s.checkpoint, nil
}

func (s *sourceStub) RecheckOffline(_ context.Context, span OfflineSpan) (bool, error) {
	s.span, s.calls = span, append(s.calls, "device")
	return s.offline, s.unknown
}

// sourceRig 是一台设备的一个窗口，每次提交的状态由下一次求值读取。
type sourceRig struct {
	*harness
	s   *sourceStub
	reg *prometheus.Registry
}

func newSourceRig(t *testing.T, src ruleengine.Source, w ruleengine.Window) *sourceRig {
	t.Helper()
	r := &sourceRig{harness: fresh(t), s: &sourceStub{}, reg: prometheus.NewRegistry()}
	w.Lateness, w.OnEnter, w.OnExit = new(time.Duration(0)), "enter", "exit"
	d := ruleengine.Definition{
		FormatVersion: 1, Trigger: ruleengine.Trigger{Kind: src}, EntryID: "window", Nodes: []ruleengine.Node{
			{ID: "window", Version: 1, Window: &w},
			{ID: "enter", Version: 1, Stop: &ruleengine.Stop{}},
			{ID: "exit", Version: 1, Stop: &ruleengine.Stop{}},
		},
	}
	if src == ruleengine.Property {
		d.Trigger.Fields, d.Trigger.Primary = []string{"temp"}, "temp"
		d.Reads = []ruleengine.Read{{Alias: "temp", Path: "temp", Kind: ruleengine.Point, Type: ruleengine.Double}}
	}
	p, ds := ruleengine.Compile(t.Context(), d, ruleengine.Schema{}, ruleengine.Capabilities{})
	require.Empty(t, ds)
	r.b.Parameters, ds = p.Bind(nil, nil)
	require.Empty(t, ds)
	r.b.Plan, r.b.Definition, r.b.DeviceID, r.b.ProductID = p, d, id(), id()
	r.e = New(Dependencies{
		Internal: allow, External: allow, Store: r.s, Catalog: r.harness, Clock: r.clk, Coverage: r.s, Remote: r.s,
		Metrics: observe.New(r.reg),
	})
	return r
}

func (r *sourceRig) input() Input {
	now := r.clk.Now()
	return Input{
		Consumer: "rule-eval", ObjectType: "DEVICE", Position: SourcePosition{Stream: "EVENTS_0", First: 11, Sequence: 12},
		Envelope: ruleengine.Envelope{
			TenantID: r.b.TenantID, ProductID: r.b.ProductID, DeviceID: r.b.DeviceID, ObjectID: r.b.DeviceID,
			MID: id(), Source: r.b.Definition.Trigger.Kind, EventTime: now, ReceiveTime: now,
		},
	}
}

func (r *sourceRig) point(v float64) Input {
	in := r.input()
	in.Envelope.Fields = map[string]ruleengine.Reading{"temp": {
		Value:      ruleengine.Value{Type: ruleengine.Double, Double: v},
		SampleTime: in.Envelope.EventTime, ModelVersion: 1, Eligible: true,
	}}
	return in
}

// expire 推进到等待到期后结算。
func (r *sourceRig) expire(t *testing.T) error {
	t.Helper()
	s := r.s.checkpoint.Snapshot
	require.False(t, s.FireTime.IsZero())
	if wait := s.FireTime.Sub(r.clk.Now()); wait > 0 {
		r.clk.Advance(wait)
	}
	w := Wake{
		TenantID: r.b.TenantID, RuleID: r.b.RuleID, ProductID: r.b.ProductID, DeviceID: r.b.DeviceID,
		Source: r.b.Definition.Trigger.Kind, SourceCut: 7, IntentID: id(),
	}
	w.ID, w.BindingID, w.ObjectID, w.ObjectType = r.s.checkpoint.WaitID, r.b.BindingID, r.b.DeviceID, "DEVICE"
	w.Generation, w.StateEpoch, w.FireAt, w.FireID = s.Generation, s.Key.Epoch, s.FireTime, id()
	return r.keep(r.e.settle(t.Context(), w))
}

func (r *sourceRig) feed(t *testing.T, in Input) error {
	t.Helper()
	_, err := r.e.Process(t.Context(), in)
	return r.keep(err)
}

// keep 把已提交的状态留给下一次求值，设备缺口与状态无关，保持不变。
func (r *sourceRig) keep(err error) error {
	if err == nil && len(r.s.last.Items) == 1 && r.s.last.Items[0].After.Changed {
		d := &r.s.last.Items[0]
		r.s.checkpoint = Checkpoint{
			ID: d.Before.ID, WaitID: d.Before.WaitID, Snapshot: d.After.Next, Found: true,
			GapEnd: r.s.checkpoint.GapEnd,
		}
	}
	r.s.last = Batch{}
	return err
}

func (r *sourceRig) resumed(t *testing.T) (n int) {
	t.Helper()
	families, err := r.reg.Gather()
	require.NoError(t, err)
	for _, f := range families {
		for _, sample := range f.GetMetric() {
			if f.GetName() == "iot_rule_source_resumes_total" {
				n += int(sample.GetCounter().GetValue())
			}
		}
	}
	return n
}

// 到期时跨越缺口就重新计时，不等旧截点。之后的到期仍须等截点，计满一个宽度后照常告警。
func TestWindowRestartsOnExpiry(t *testing.T) {
	for _, scope := range []string{"partition", "device"} {
		t.Run(scope, func(t *testing.T) {
			r := newSourceRig(t, ruleengine.Property, ruleengine.Window{
				Kind: ruleengine.Missing, FirstGrace: time.Hour * 24, Width: 10 * time.Minute,
			})
			require.NoError(t, r.feed(t, r.point(1)))
			require.Equal(t, []string{"position", "state"}, r.s.calls, "先读位置，再读状态与设备缺口")
			require.Equal(t, SourceWindow{
				DeviceID: r.b.DeviceID, Source: ruleengine.Property,
				Input: SourcePosition{Stream: "EVENTS_0", First: 11, Sequence: 12},
			}, r.s.requested)

			gap := r.clk.Now().Add(3 * time.Minute)
			if scope == "partition" {
				r.s.check.GapEnd = gap
			} else {
				r.s.checkpoint.GapEnd = gap
			}
			r.s.check.Pending = true
			origin := r.s.checkpoint.Snapshot.ValidFrom
			require.NoError(t, r.expire(t))
			require.Empty(t, r.s.retried, "截点可能属于重建之前的流，不能等待")
			got := r.s.checkpoint
			require.False(t, got.Snapshot.Active)
			require.Equal(t, gap.Add(time.Microsecond), got.Snapshot.ResumedAt)
			require.Equal(t, origin, got.Snapshot.ValidFrom, "上一版本按绑定的生效时刻核对快照")
			require.Equal(t, gap.Add(10*time.Minute+time.Millisecond), got.Snapshot.FireTime)
			require.Equal(t, 1, r.resumed(t))

			require.NoError(t, r.expire(t))
			require.Len(t, r.s.retried, 1, "已经重新计时，界限之后的截点仍须等待")
			r.s.check.Pending = false
			require.NoError(t, r.expire(t))
			require.True(t, r.s.checkpoint.Snapshot.Active, "设备一直沉默仍要告警")
			require.Equal(t, 1, r.resumed(t))
		})
	}
}

// 普通观测须等前序位置处理完，再从界限之后重新计时。
func TestWindowRestartsOnInput(t *testing.T) {
	r := newSourceRig(t, ruleengine.Property, ruleengine.Window{
		Kind: ruleengine.Hold, Enter: "obs.temp > 6.0", Exit: "obs.temp < 5.0", EnterFor: 10 * time.Minute,
		ExitFor: 10 * time.Minute, MaxGap: 10 * time.Minute,
	})
	require.NoError(t, r.feed(t, r.point(9)))
	r.s.checkpoint.GapEnd = r.clk.Now().Add(2 * time.Minute)
	r.s.check.Pending = true
	r.clk.Advance(5 * time.Minute)
	require.ErrorIs(t, r.feed(t, r.point(9)), ErrSourceBacklog)
	r.s.check.Pending = false
	require.NoError(t, r.feed(t, r.point(9)))
	require.Equal(t, r.clk.Now().Add(10*time.Minute), r.s.checkpoint.Snapshot.FireTime)
	require.NoError(t, r.expire(t))
	require.True(t, r.s.checkpoint.Snapshot.Active)
	require.Equal(t, 1, r.resumed(t))

	r.clk.Advance(time.Minute)
	r.s.down = errDown
	require.ErrorIs(t, r.feed(t, r.point(9)), errDown)
	r.s.down = nil
	require.NoError(t, r.feed(t, r.point(2)))
	r.s.down = errDown
	require.ErrorIs(t, r.expire(t), errDown)
	require.Equal(t, []SourceCheck{{Pending: true, Target: 7}}, r.s.retried, "核对失败时保留原截点重试")
}

// 离线窗口的起点是断开时刻。只有断开之后可能丢过上线事件时才向 device 核对。
func TestWindowRechecksOffline(t *testing.T) {
	prepare := func(t *testing.T, gap time.Duration) *sourceRig {
		t.Helper()
		r := newSourceRig(t, ruleengine.Status, ruleengine.Window{Kind: ruleengine.Offline, Width: 5 * time.Minute})
		in := r.input()
		in.Envelope.State, in.Envelope.Epoch = "OFFLINE", 4
		r.s.checkpoint.GapEnd = in.Envelope.EventTime.Add(gap)
		require.NoError(t, r.feed(t, in))
		require.Zero(t, r.resumed(t), "离线事件本身不重新计时")
		r.s.calls = nil
		return r
	}
	t.Run("before", func(t *testing.T) {
		r := prepare(t, -time.Microsecond)
		require.NoError(t, r.expire(t))
		require.True(t, r.s.checkpoint.Snapshot.Active)
		require.Equal(t, []string{"position", "state"}, r.s.calls)
	})
	t.Run("still offline", func(t *testing.T) {
		r := prepare(t, time.Minute)
		r.s.offline, r.s.check.Pending = true, true
		require.NoError(t, r.expire(t))
		require.True(t, r.s.checkpoint.Snapshot.Active, "device 已证实仍在离线，不必等截点")
		require.Equal(t, OfflineSpan{
			TenantID: r.b.TenantID, ProductID: r.b.ProductID, DeviceID: r.b.DeviceID, Epoch: 4,
		}, r.s.span)
		require.Zero(t, r.resumed(t))
	})
	t.Run("back online", func(t *testing.T) {
		r := prepare(t, time.Minute)
		r.s.unknown = errDown
		require.ErrorIs(t, r.expire(t), errDown)
		require.Equal(t, []time.Duration{time.Second}, r.s.delays, "核对不成功时保留等待")
		r.s.unknown = nil
		require.NoError(t, r.expire(t))
		got := r.s.checkpoint
		require.False(t, got.Snapshot.Active)
		require.True(t, got.Snapshot.FireTime.IsZero())
		require.True(t, got.Snapshot.ResumedAt.IsZero())
		require.Equal(t, 1, r.resumed(t))
	})
}

func TestRecheckDelay(t *testing.T) {
	want := []time.Duration{1, 1, 2, 4, 8, 16, 32, 60, 60}
	for lease, seconds := range want {
		require.Equal(t, seconds*time.Second, recheckDelay(int64(lease)))
	}
	require.Equal(t, time.Minute, recheckDelay(1<<40))
}

// 聚合、安全与首次激活不依赖设备上报的连续性。
func TestWindowCoverageScope(t *testing.T) {
	for source, want := range map[ruleengine.Source]bool{
		ruleengine.Property: true, ruleengine.Event: true, ruleengine.Status: true,
		ruleengine.Aggregate: false, ruleengine.Security: false,
	} {
		st := ruleengine.Stimulus{Kind: ruleengine.Observe, Envelope: ruleengine.Envelope{Source: source}}
		require.Equal(t, want, contiguous(&st), source)
		st.Kind = ruleengine.Activate
		require.False(t, contiguous(&st), source)
	}
	require.ErrorIs(t, budgetExceeded(), ruleengine.ErrBudget)
	require.NotEmpty(t, (&windowPending{}).Error())
}
