//go:build integration

package data_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

func TestSecurityRetiredSource(t *testing.T) {
	e := newSampleEnv(t)
	ctx := t.Context()
	a, b := idgen.New(), idgen.New()
	samples := make([]re.Envelope, 0, 11)
	for i := 1; i <= 11; i++ {
		end := testNow.Add(time.Duration(i) * time.Minute)
		e.clk.Set(end)
		if i <= 5 {
			w := e.window(a, end, 0)
			if i == 4 {
				w.Retired = true
				_, err := e.u.Report(ctx, w)
				require.Error(t, err, "四个零桶不能提前退场，事务须回滚")
			}
			w.Retired = i == 5
			_, err := e.u.Report(ctx, w)
			require.NoError(t, err)
			if w.Retired {
				dup, err := e.u.Report(ctx, w)
				require.NoError(t, err)
				require.True(t, dup)
				w.Retired = false
				_, err = e.u.Report(ctx, w)
				require.ErrorIs(t, err, biz.ErrConflict)
			}
		}
		failures := int64(24)
		if i == 7 || i == 8 {
			failures = 50
		}
		_, err := e.u.Report(ctx, e.window(b, end, failures))
		require.NoError(t, err)
		sample := e.mqttMinute(t, end)
		require.Equal(t, i > 1, sample.Complete)
		samples = append(samples, sample)
	}
	require.Equal(t, []int{8, -11}, mqttTransitions(t, samples))
	// 退场后再次活跃必须建立新基线。
	end := testNow.Add(12 * time.Minute)
	e.clk.Set(end)
	for _, id := range []uuid.UUID{a, b} {
		_, err := e.u.Report(ctx, e.window(id, end, 0))
		require.NoError(t, err)
	}
	require.False(t, e.mqttMinute(t, end).Complete)
}

func TestSecurityMissingSource(t *testing.T) {
	e := newSampleEnv(t)
	ctx := t.Context()
	a, b := idgen.New(), idgen.New()
	samples := make([]re.Envelope, 0, 11)
	for i := 1; i <= 11; i++ {
		end := testNow.Add(time.Duration(i) * time.Minute)
		e.clk.Set(end)
		if i <= 5 {
			_, err := e.u.Report(ctx, e.window(a, end, 0))
			require.NoError(t, err)
		}
		failures := int64(24)
		if i == 2 || i == 3 {
			failures = 50
		}
		_, err := e.u.Report(ctx, e.window(b, end, failures))
		require.NoError(t, err)
		sample := e.mqttMinute(t, end)
		require.Equal(t, i > 1 && i <= 5, sample.Complete, "missing boot at %d", i)
		samples = append(samples, sample)
	}
	require.Equal(t, []int{3}, mqttTransitions(t, samples))
	// 原始窗口到期后仍要保留无法解释的缺报，不能仅凭另一节点后续低值宣布恢复。
	for i := range 2 {
		end := testNow.Add(8*24*time.Hour + time.Duration(i)*time.Minute)
		e.clk.Set(end)
		_, err := e.u.Report(ctx, e.window(b, end, 2))
		require.NoError(t, err)
		require.False(t, e.mqttMinute(t, end).Complete)
	}
	var n int
	require.NoError(t, e.admin.QueryRow(ctx, `SELECT count(*) FROM device_security_window
  WHERE tenant_id=$1 AND boot_id=$2`, e.tenant, a).Scan(&n))
	require.Zero(t, n)
}

func (e *sampleEnv) mqttMinute(t *testing.T, end time.Time) re.Envelope {
	t.Helper()
	e.clk.Advance(30 * time.Second)
	require.NoError(t, e.u.RunOnce(t.Context()))
	sample := re.Envelope{
		TenantID: e.tenant.String(), ObjectID: e.tenant.String(), BindingID: "mqtt", Source: re.Security,
		SecurityKind: "AUTH_FAILURE", WindowStart: end.Add(-time.Minute), WindowEnd: end, EventTime: end, ReceiveTime: e.clk.Now(),
	}
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT event_id,complete,value FROM security_sample
  WHERE tenant_id=$1 AND kind='AUTH_FAILURE' AND window_end=$2`, e.tenant, end).
		Scan(&sample.MID, &sample.Complete, &sample.Value))
	return sample
}

// 正数代表第几分钟开警，负数代表第几分钟恢复。
func mqttTransitions(t *testing.T, samples []re.Envelope) []int {
	t.Helper()
	def := re.Definition{
		FormatVersion: 1, Trigger: re.Trigger{Kind: re.Security, SecurityKind: "AUTH_FAILURE"}, EntryID: "mqtt",
		Nodes: []re.Node{
			{ID: "mqtt", Version: 1, Window: &re.Window{
				Kind: re.SecurityWindow, Lateness: new(time.Duration(0)), OnEnter: "raise", OnExit: "clear",
			}},
			{ID: "raise", Version: 1, Action: &re.Action{Kind: re.ManagedSignal, Signal: "RAISE"}},
			{ID: "clear", Version: 1, Action: &re.Action{Kind: re.ManagedSignal, Signal: "CLEAR"}},
		},
		Guard: re.Guard{Rate: 100},
	}
	plan, ds := re.Compile(t.Context(), def, re.Schema{}, re.Capabilities{Managed: true})
	require.Empty(t, ds)
	params, ds := plan.Bind(nil, nil)
	require.Empty(t, ds)
	first := &samples[0]
	state := re.Snapshot{
		Key: re.StateKey{
			TenantID: first.TenantID, BindingID: first.BindingID, ObjectID: first.ObjectID,
			ObjectType: "PLATFORM", NodeID: "mqtt", Epoch: "first",
		},
		Semantic: plan.StateDigest(params), ValidFrom: first.WindowStart,
	}
	var result []int
	for i := range samples {
		d, err := plan.Step(t.Context(), re.Frame{Params: params}, state, re.Stimulus{
			Kind: re.Observe, Now: samples[i].ReceiveTime, Envelope: samples[i],
		})
		require.NoError(t, err)
		if len(d.Actions) > 0 {
			minute := i + 1
			if d.Recovery {
				minute = -minute
			}
			result = append(result, minute)
		}
		state = d.Next
	}
	return result
}
