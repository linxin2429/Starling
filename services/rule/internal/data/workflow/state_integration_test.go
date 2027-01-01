//go:build integration

package workflow

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type testScheduler struct {
	wf.Scheduler
	w      wf.Wake
	proof  wf.TimerProof
	events []wf.CronEvent
}

func (ts *testScheduler) Timers(_ context.Context, ws []wf.Wake, cancel bool) ([]wf.TimerProof, error) {
	if len(ws) != 1 {
		return nil, corrupt()
	}
	w := ws[0]
	ts.w = w
	mid := uid()
	proof := wf.TimerProof{
		TenantID: w.TenantID, Kind: w.Kind, ID: w.ID, FireID: mid, MID: mid, Generation: w.Generation, FireAt: w.FireAt,
		PayloadDigest: sha256.Sum256(w.Payload), Digest: sha256.Sum256([]byte(mid)), Status: "CREATED",
	}
	if cancel {
		proof.Status = "CANCELED"
	}
	ts.proof = proof
	return []wf.TimerProof{proof}, nil
}

func (ts *testScheduler) Timer(context.Context, wf.Wake) (wf.TimerProof, error) {
	proof := ts.proof
	proof.Status = "FIRED"
	return proof, nil
}

type testRemote struct {
	wf.Remote
	result              wf.Result
	issueErr, lookupErr error
}

func (r *testRemote) Issue(context.Context, wf.Action) (wf.Result, error) {
	return r.result, r.issueErr
}

func (r *testRemote) Lookup(context.Context, wf.Action) (wf.Result, error) {
	return r.result, r.lookupErr
}

func (r *testRemote) RecheckOffline(context.Context, wf.OfflineSpan) (bool, error) { return true, nil }

func monitor() re.Definition {
	return re.Definition{
		FormatVersion: 1, EntryID: "monitor", Trigger: re.Trigger{
			Kind: re.Property, Primary: "temp",
			Fields: []string{"temp"},
		},
		Reads: []re.Read{{Alias: "t", Path: "temp", Kind: re.Point, Type: re.Double, Unit: "℃"}},
		Nodes: []re.Node{
			{ID: "monitor", Version: 1, Window: &re.Window{
				Kind: re.Hold, Lateness: new(time.Duration(0)), Enter: "obs.t >= 8.0", Exit: "obs.t <= 3.0",
				EnterFor: 10 * time.Second, ExitFor: 10 * time.Second, MaxGap: 20 * time.Second,
				OnEnter: "hot", OnExit: "cool",
			}},
			{ID: "hot", Version: 1, Action: &re.Action{Kind: re.ManagedSignal, Signal: "RAISE"}},
			{ID: "cool", Version: 1, Action: &re.Action{Kind: re.ManagedSignal, Signal: "CLEAR"}},
		},
	}
}

func (x *rig) device() {
	b := &x.cat.b
	b.DeviceID, b.ProductID, b.MembershipSegmentID = uid(), uid(), uid()
	b.ModelVersion, b.ScriptVersion = 1, 1
	b.PolicyID, b.PolicyRevision = uid(), 1
	b.Grant.Permissions = []string{
		"alarm:policy:manage", "device:device:read", "product:thingModel:read",
		"rule:rule:publish",
	}
	b.Members = []wf.Member{{
		DeviceID: b.DeviceID, ProductID: b.ProductID, Role: "SOURCE", ModelVersion: 1, ScriptVersion: 1,
		BindingID: b.BindingID, BindingRevision: 1, MembershipSegmentID: b.MembershipSegmentID,
	}}
}

func (x *rig) point(value float64) wf.Input {
	b := &x.cat.b
	now := x.db.now()
	id := uid()
	return wf.Input{
		Consumer: "rule-eval", ObjectType: "DEVICE", Digest: sha256.Sum256([]byte(id)),
		Envelope: re.Envelope{
			TenantID: x.tenant, MID: id, DeviceID: b.DeviceID, ObjectID: b.DeviceID, ProductID: b.ProductID,
			ReceiveTime: now, EventTime: now, Source: re.Property,
			Fields: map[string]re.Reading{"temp": {
				Value: re.Value{Type: re.Double, Double: value}, SampleTime: now, ModelVersion: 1,
				Proven: true, Eligible: true, Complete: true,
			}},
		},
	}
}

func (x *rig) checkpoint(t *testing.T) wf.Checkpoint {
	t.Helper()
	b := &x.cat.b
	key := re.StateKey{
		TenantID: x.tenant, BindingID: b.BindingID, ObjectType: "DEVICE", ObjectID: b.DeviceID,
		Epoch: b.StateEpoch, NodeID: "monitor",
	}
	cp, err := x.db.LoadState(t.Context(), key, b.ValidFrom, b.Plan.StateDigest(b.Parameters))
	require.NoError(t, err)
	return cp
}

func (x *rig) tick(t *testing.T, op string) {
	t.Helper()
	n, err := x.engine.TickTimers(t.Context(), x.tenant, op, 32)
	require.NoError(t, err)
	require.Equal(t, 1, n)
}

func stateFlow(t *testing.T, x *rig) {
	x.device()
	x.compile(t, monitor())
	sched := &testScheduler{}
	remote := &testRemote{}
	x.engine.Scheduler = sched
	x.engine.Remote = remote
	ctx := t.Context()
	first := x.point(12)
	out, err := x.engine.Process(ctx, first)
	require.NoError(t, err)
	require.Empty(t, out.Executions)
	first.Redelivered = true
	out, err = x.engine.Process(ctx, first)
	require.NoError(t, err)
	require.True(t, out.Duplicate)
	cp := x.checkpoint(t)
	require.True(t, cp.Found)
	require.False(t, cp.Snapshot.Active)
	x.tick(t, wf.Register)
	proof := sched.proof
	x.clk.Advance(10 * time.Second)
	require.NoError(t, x.engine.ObserveTimer(ctx, proof))
	x.tick(t, wf.Settle)
	require.NoError(t, x.engine.ObserveTimer(ctx, proof))
	after := x.checkpoint(t)
	require.True(t, after.Snapshot.Active)
	require.Equal(t, cp.ID, after.ID)
	a := x.claim(t, "ACTION")
	require.Equal(t, "RAISE", a.Intent.Signal)
	require.NotEmpty(t, a.Wire)
	b := &x.cat.b
	key := wf.SignalKey{
		TenantID: x.tenant, PolicyID: b.PolicyID, ObjectType: "DEVICE", ObjectID: b.DeviceID,
		PolicyRevision: b.PolicyRevision, Sequence: 1,
	}
	sig, err := x.engine.GetAlarmSignal(ctx, key)
	require.NoError(t, err)
	require.Equal(t, a.View.ID, sig.ActionID)
	require.Equal(t, a.Wire, sig.Signal)
	var body alarmv1.AlarmSignal
	require.NoError(t, proto.Unmarshal(sig.Signal, &body))
	require.Equal(t, alarmv1.SignalKind_SIGNAL_KIND_RAISE, body.GetSignal())
	allowed, err := x.engine.CheckManagedAction(ctx, x.tenant, b.PolicyID, 1, b.DeviceID, sig.ActionID)
	require.NoError(t, err)
	require.True(t, allowed)
	remote.issueErr = errorx.Unavailable(errorx.ReasonUnavailable, "应答丢失")
	err = x.engine.Deliver(ctx, a)
	require.Error(t, err)
	require.EqualError(t, err, remote.issueErr.Error())
	x.clk.Advance(time.Second)
	retry := x.claim(t, "ACTION")
	require.True(t, retry.Armed)
	require.Equal(t, a.Dispatch.RequestID, retry.Dispatch.RequestID)
	remote.result = wf.Result{Status: wf.Succeeded, Revision: 1, DownstreamID: uid(), CompletedAt: x.db.now()}
	require.NoError(t, x.engine.Deliver(ctx, retry))
	require.Equal(t, wf.Succeeded, x.execution(t, a.View.ExecutionID).Status)

	// 不兼容的新代只能继承可能活动标记，独立证明恢复条件。丢失到期通知由主动查询修复。
	b.ValidFrom, b.StateEpoch, b.PolicyRevision = x.db.now(), uid(), 2
	before := x.checkpoint(t)
	require.False(t, before.Found)
	require.False(t, before.Snapshot.Active)
	require.True(t, before.Snapshot.PossiblyActive)
	_, err = x.engine.Process(ctx, x.point(2))
	require.NoError(t, err)
	fresh := x.checkpoint(t)
	require.True(t, fresh.Snapshot.PossiblyActive)
	require.False(t, fresh.Snapshot.Active)
	require.NotEqual(t, after.ID, fresh.ID)
	x.tick(t, wf.Register)
	x.clk.Advance(15 * time.Second)
	x.tick(t, wf.Lookup)
	x.tick(t, wf.Settle)
	a = x.claim(t, "ACTION")
	require.Equal(t, "CLEAR", a.Intent.Signal)
	require.False(t, x.checkpoint(t).Snapshot.PossiblyActive)
	remote.issueErr = nil
	require.NoError(t, x.engine.Deliver(ctx, a))
	key.PolicyRevision = 2
	sig, err = x.engine.GetAlarmSignal(ctx, key)
	require.NoError(t, err)
	require.NoError(t, proto.Unmarshal(sig.Signal, &body))
	require.Equal(t, alarmv1.SignalKind_SIGNAL_KIND_CLEAR, body.GetSignal())
}
