//go:build integration

package server

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/pki/conf"
	"github.com/linxin2429/Starling/services/pki/internal/data"
)

func TestSecurityClockCorrection(t *testing.T) {
	cfg := conf.DefaultConfig()
	e := &testEnv{cfg: &cfg, tenant: idgen.NewString(), config: "../../../configs/pki.yaml"}
	prepareDB(t, e)
	metrics, err := data.NewMetrics(prometheus.NewRegistry())
	require.NoError(t, err)
	at := time.Date(2026, 12, 3, 9, 30, 15, 123000, time.UTC)
	collect := func(t *testing.T, now time.Time) {
		t.Helper()
		store, err := data.New(e.app, e.platform, nil, clock.NewFake(now), metrics, nil)
		require.NoError(t, err)
		require.NoError(t, store.CollectSecurity(t.Context()))
	}
	for _, offset := range []time.Duration{0, -time.Hour} {
		t.Run(offset.String(), func(t *testing.T) {
			tenant := idgen.NewString()
			cert := e.addLeaves(t, tenant, 1, at.Add(-2*time.Hour), at.Add(time.Hour))
			collect(t, at)
			active := e.leafReading(t, cert, tenant)
			now := at.Add(offset)
			_, err := e.admin.Exec(t.Context(), "UPDATE device_certificate SET revoked_at=$1,revision=2 WHERE id=$2", now, cert)
			require.NoError(t, err)
			collect(t, now)
			collect(t, now)
			e.sampleCount(t, tenant, 2)
			terminal := e.leafReading(t, cert, tenant)
			require.True(t, terminal.Resolved)
			require.True(t, terminal.WindowEnd.After(active.WindowEnd))
			verifySingleClear(t, active, terminal)
		})
	}
}

func (e *testEnv) leafReading(t *testing.T, cert uuid.UUID, tenant string) re.Envelope {
	t.Helper()
	s, event := e.latestSecurityEvent(t, cert, tenant)
	return re.Envelope{
		TenantID: tenant, MID: event.GetId(), ObjectID: s.GetSubjectId(), BindingID: "leaf", Source: re.Security,
		SecurityKind: "CERT_EXPIRING", EventTime: s.GetWindowEnd().AsTime(), ReceiveTime: event.GetOccurTime().AsTime(),
		WindowStart: s.GetWindowStart().AsTime(), WindowEnd: s.GetWindowEnd().AsTime(),
		Complete: s.GetComplete(), Resolved: s.GetResolved(), Value: s.GetValue(),
	}
}

func verifySingleClear(t *testing.T, active, terminal re.Envelope) {
	t.Helper()
	def := re.Definition{
		FormatVersion: 1, Trigger: re.Trigger{Kind: re.Security, SecurityKind: "CERT_EXPIRING"}, EntryID: "expiry",
		Nodes: []re.Node{
			{ID: "expiry", Version: 1, Window: &re.Window{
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
	state := re.Snapshot{
		Key: re.StateKey{
			TenantID: active.TenantID, BindingID: active.BindingID, ObjectID: active.ObjectID,
			ObjectType: "PLATFORM", NodeID: "expiry", Epoch: "first",
		},
		Semantic: plan.StateDigest(params), ValidFrom: active.WindowStart,
	}
	readings := []re.Envelope{active, terminal, terminal}
	for i := range readings {
		reading := &readings[i]
		d, err := plan.Step(t.Context(), re.Frame{Params: params}, state, re.Stimulus{
			Kind: re.Observe, Now: reading.ReceiveTime, Envelope: *reading,
		})
		require.NoError(t, err)
		require.Equal(t, i == 0, d.Next.Active)
		require.Equal(t, i == 1, d.Recovery)
		if i < 2 {
			require.Len(t, d.Actions, 1)
		} else {
			require.Empty(t, d.Actions)
		}
		state = d.Next
	}
}
