//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

// 每轮使用独立租户、密钥和时钟。两版均经受理、任务队列、正式发布事务和到时封口。
func TestHandoverMatrixCatalog(t *testing.T) {
	pools := testkit.Open(t)
	bus, _ := releaseBus(t, pools.App)
	for _, tc := range []struct {
		name   string
		offset time.Duration
		order  matrixOrder
	}{
		{"T299", 299 * time.Second, sealFirst},
		{"T300/seal-first", 300 * time.Second, sealFirst},
		{"T300/q-first", 300 * time.Second, observationFirst},
		{"T301/numbered", 301 * time.Second, signalFirst},
		{"T301/review", 301 * time.Second, unassigned},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &matrixCatalog{releaseReplica: openSurvivor(t, pools)}
			m.prepare(t, bus, tc.offset)
			m.handover(t, tc.order)
		})
	}
}

type matrixOrder int

const (
	sealFirst matrixOrder = iota
	observationFirst
	signalFirst
	unassigned
)

type matrixCatalog struct {
	*releaseReplica
	q, r           catalog.Release
	cut, due       time.Time
	a, b           wf.Binding
	first, second  wf.Checkpoint
	aTimer, bTimer wf.TimerProof
}

func (m *matrixCatalog) publish(t *testing.T, bus *mq.Conn, rev int64) catalog.Release {
	t.Helper()
	p := m.policy(rev)
	limit := 6.0
	if rev == 2 {
		limit = 9
	}
	p.Template = catalog.AlarmTemplate{
		Kind: "THRESHOLD", Identifier: "temperature", Unit: "℃",
		Base: catalog.Settings{
			Threshold: new(8.0), Recovery: new(5.0), RaiseAfter: new(300 * time.Second),
			ClearAfter: new(60 * time.Second), MaxGap: new(90 * time.Second), Lateness: new(time.Duration(0)),
		},
		Overrides: map[string]catalog.Settings{m.B: {Threshold: new(limit), Recovery: new(4.0)}},
	}
	_, err := m.cat.Manage(t.Context(), p)
	require.NoError(t, err)
	return m.recoverTask(t, bus, rev)
}

func (m *matrixCatalog) binding(t *testing.T, device string, at time.Time) wf.Binding {
	t.Helper()
	b, err := m.selectAt(t.Context(), device, at)
	require.NoError(t, err)
	return b
}

func (m *matrixCatalog) load(t *testing.T, b wf.Binding) wf.Checkpoint {
	t.Helper()
	key := re.StateKey{
		TenantID: m.Tenant, BindingID: b.BindingID, ObjectType: "DEVICE", ObjectID: b.DeviceID,
		Epoch: b.StateEpoch, NodeID: "monitor",
	}
	cp, err := m.storage.LoadState(t.Context(), key, b.ValidFrom, b.Plan.StateDigest(b.Parameters))
	require.NoError(t, err)
	return cp
}

func (m *matrixCatalog) sample(t *testing.T, device string, value float64, at time.Time, version string) {
	t.Helper()
	m.advance(t, at)
	in := m.point(device, at)
	point := in.Envelope.Fields["temperature"]
	point.Value.Double = value
	in.Envelope.Fields["temperature"] = point
	out, err := m.runtime.Process(t.Context(), in)
	require.NoError(t, err)
	require.Empty(t, out.Executions)
	m.decision(t, in, version)
}

func (m *matrixCatalog) prepare(t *testing.T, bus *mq.Conn, offset time.Duration) {
	t.Helper()
	m.q = m.publish(t, bus, 1)
	start := m.q.EffectiveAt
	m.due = start.Add(300 * time.Second)
	m.cut = start.Add(offset)
	m.advance(t, start)
	require.NoError(t, m.cat.Refresh(t.Context(), m.Tenant))
	sched := &releaseScheduler{due: map[string]wf.TimerProof{}}
	m.runtime.Scheduler = sched
	m.a, m.b = m.binding(t, m.A, start), m.binding(t, m.B, start)
	for i := range 5 {
		at := start.Add(time.Duration(i) * time.Minute)
		m.sample(t, m.A, 9, at, m.q.Version.ID)
		m.sample(t, m.B, 7, at, m.q.Version.ID)
	}
	m.tick(t, wf.Register, 2)
	m.aTimer, m.bTimer = sched.due[m.A], sched.due[m.B]
	m.first, m.second = m.load(t, m.a), m.load(t, m.b)
	for _, cp := range []*wf.Checkpoint{&m.first, &m.second} {
		require.True(t, cp.Found)
		require.NotEmpty(t, cp.WaitID)
		require.True(t, cp.Snapshot.Deadline.Equal(m.due))
		require.True(t, cp.Snapshot.FireTime.Equal(m.due))
	}
	require.True(t, m.aTimer.FireAt.Equal(m.due))
	require.True(t, m.bTimer.FireAt.Equal(m.due))
	// 发布点取自目录承诺的三秒覆盖上界，必须让正式生效点精确命中目标。
	m.advance(t, m.cut.Add(-3*time.Second))
	m.r = m.publish(t, bus, 2)
	require.True(t, m.r.EffectiveAt.Equal(m.cut), "预期 %s，实际 %s", m.cut, m.r.EffectiveAt)
	require.False(t, m.r.Sealed)
	require.NoError(t, m.cat.Refresh(t.Context(), m.Tenant))
}

func (m *matrixCatalog) handover(t *testing.T, order matrixOrder) {
	t.Helper()
	ctx := t.Context()
	original := m.seal(t, order)
	m.sample(t, m.C, 9, m.cut, m.r.Version.ID)
	a, b := m.binding(t, m.A, m.cut), m.binding(t, m.B, m.cut)
	require.Equal(t, m.a.StateEpoch, a.StateEpoch)
	require.Equal(t, m.a.ValidFrom, a.ValidFrom)
	require.NotEqual(t, m.b.StateEpoch, b.StateEpoch)
	require.Equal(t, m.first.ID, m.load(t, a).ID)
	require.False(t, m.load(t, b).Found)
	if !m.due.Before(m.cut) {
		require.Equal(t, m.first.WaitID, m.load(t, a).WaitID)
	}
	if m.cut.Equal(m.due) {
		m.raise(t, m.r)
	}
	m.sample(t, m.C, 9, m.cut.Add(time.Millisecond), m.r.Version.ID)
	if m.cut.Before(m.due) {
		m.raise(t, m.r)
	}
	require.True(t, m.load(t, a).Snapshot.Active)
	if len(original) > 0 {
		require.Equal(t, original, m.signal(t, m.q))
	} else {
		m.signal(t, m.r)
	}
	require.NoError(t, m.runtime.ObserveTimer(ctx, m.bTimer))
	m.tick(t, wf.Settle, 1)
	require.NoError(t, m.runtime.ObserveTimer(ctx, m.aTimer))
	require.NoError(t, m.runtime.ObserveTimer(ctx, m.bTimer))
	m.tick(t, wf.Settle, 0)
	at := m.clock.Now().Add(time.Millisecond)
	m.sample(t, m.B, 10, at, m.r.Version.ID)
	fresh := m.load(t, b)
	require.True(t, fresh.Found)
	require.NotEqual(t, m.second.ID, fresh.ID)
	require.NotEqual(t, m.second.WaitID, fresh.WaitID)
	require.NotEmpty(t, fresh.WaitID)
	require.True(t, fresh.Snapshot.Deadline.Equal(at.Add(300*time.Second)))
	require.False(t, fresh.Snapshot.Active)
	m.totals(t)
}

func (m *matrixCatalog) raise(t *testing.T, v catalog.Release) {
	t.Helper()
	m.sample(t, m.A, 9, m.due, v.Version.ID)
	require.NoError(t, m.runtime.ObserveTimer(t.Context(), m.aTimer))
	m.tick(t, wf.Settle, 1)
}

func (m *matrixCatalog) signal(t *testing.T, v catalog.Release) []byte {
	t.Helper()
	rev := v.Version.Spec.Draft.Managed.Revision
	got, err := m.runtime.GetAlarmSignal(t.Context(), wf.SignalKey{
		TenantID: m.Tenant, PolicyID: m.Policy,
		ObjectType: "DEVICE", ObjectID: m.A, PolicyRevision: rev, Sequence: 1,
	})
	require.NoError(t, err)
	var sig alarmv1.AlarmSignal
	require.NoError(t, proto.Unmarshal(got.Signal, &sig))
	require.Equal(t, alarmv1.SignalKind_SIGNAL_KIND_RAISE, sig.GetSignal())
	require.Equal(t, v.Version.ID, sig.GetVersionId())
	require.Equal(t, rev, sig.GetPolicyRevision())
	require.Equal(t, int64(1), sig.GetSignalSeq())
	require.Equal(t, got.ActionID, sig.GetActionId())
	require.NotEmpty(t, got.ActionID)
	require.Equal(t, m.A, sig.GetObject().GetDevice().GetDeviceId())
	require.True(t, sig.GetEvidence().GetFirstTime().AsTime().Equal(m.q.EffectiveAt))
	require.True(t, sig.GetEvidence().GetDeadline().AsTime().Equal(m.due))
	require.Equal(t, int64(6), sig.GetEvidence().GetSampleCount())
	require.True(t, sig.GetEventTime().AsTime().Equal(m.due))
	return got.Signal
}

func (m *matrixCatalog) totals(t *testing.T) {
	t.Helper()
	var n struct{ Actions, Signals, Seq int64 }
	require.NoError(t, m.reader.InTx(t.Context(), m.Tenant, func(ctx context.Context) error {
		return found(m.reader.DB.Conn(ctx).Raw(`SELECT
 (SELECT count(*) FROM rule_action WHERE tenant_id=?) AS actions,
 (SELECT count(*) FROM rule_alarm_signal WHERE tenant_id=?) AS signals,
 (SELECT sum(signal_seq) FROM rule_signal_cursor WHERE tenant_id=?) AS seq`,
			m.Tenant, m.Tenant, m.Tenant).Scan(&n))
	}))
	require.Equal(t, int64(1), n.Actions)
	require.Equal(t, int64(1), n.Signals)
	require.Equal(t, int64(1), n.Seq)
}
