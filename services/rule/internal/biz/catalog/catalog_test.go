package catalog

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func TestPublishLifecycle(t *testing.T) {
	ctx := t.Context()
	f := setup(t)
	r, b := f.save(t, stop(ruleengine.Manual), Selector{})
	p := f.plan(t, r, b)
	a := p.Actor
	valid, err := f.Validate(ctx, p)
	require.NoError(t, err)
	require.Empty(t, valid)
	bad := p
	bad.Preview = [32]byte{}
	_, err = f.Publish(ctx, bad)
	require.ErrorIs(t, err, ErrConflict)
	task, err := f.Publish(ctx, p)
	require.NoError(t, err)
	again, err := f.Publish(ctx, p)
	require.NoError(t, err)
	require.Equal(t, task.ID, again.ID)
	require.Len(t, f.store.view.Releases, 1)

	f.store.ready = false
	prepared, err := f.Prepare(ctx, a.TenantID, task.ReleaseID)
	require.NoError(t, err)
	step, err := f.Apply(ctx, prepared, Checkpoint{})
	require.NoError(t, err)
	require.False(t, step.Done)
	require.False(t, step.RetryAt.IsZero())
	f.store.ready = true
	release := f.advance(t, task.ReleaseID)
	q := Query{Actor: a, RuleID: r.ID, Limit: 2}
	versions, err := f.Versions(ctx, q)
	require.NoError(t, err)
	require.Len(t, versions, 1)
	require.Equal(t, task.VersionID, versions[0].ID)
	history, err := f.Releases(ctx, q)
	require.NoError(t, err)
	require.Equal(t, "ACTIVE", history[0].State)
	tasks, err := f.Tasks(ctx, q, "publish")
	require.NoError(t, err)
	require.Equal(t, "SUCCEEDED", tasks[0].State)
	canceled, err := f.Cancel(ctx, f.change(), task.ID, "publish")
	require.NoError(t, err)
	require.True(t, canceled.Canceled)
	selected, err := f.Select(ctx, workflow.Selection{
		TenantID: a.TenantID, RuleID: r.ID, BindingID: b.ID, VersionID: task.VersionID, At: release.EffectiveAt,
	})
	require.NoError(t, err)
	require.Len(t, selected, 1)
	require.NoError(t, f.Lock(ctx, a.TenantID, selected))
	f.store.view.Generation++
	require.ErrorIs(t, f.Lock(ctx, a.TenantID, selected), ErrConflict)
	f.Reset()
	f.Wake(a.TenantID, 1)
	require.NoError(t, f.Refresh(ctx, a.TenantID))
}

func TestManualExecution(t *testing.T) {
	ctx := t.Context()
	f := setup(t)
	r, b := f.save(t, stop(ruleengine.Manual), Selector{})
	task, err := f.Publish(ctx, f.plan(t, r, b))
	require.NoError(t, err)
	f.advance(t, task.ReleaseID)
	input := Trigger{Change: f.change(), RuleID: r.ID, BindingID: b.ID, Body: []byte("{}")}
	a := input.Actor
	e, err := f.Run(ctx, input)
	require.NoError(t, err)
	require.Equal(t, task.VersionID, e.VersionID)
	second, err := f.Run(ctx, input)
	require.NoError(t, err)
	require.Equal(t, e.ID, second.ID)
	require.NoError(t, f.Diagnose(ctx, e))
	got, err := f.Execution(ctx, a, e.ID)
	require.NoError(t, err)
	require.Equal(t, e, got)
	q := workflow.Query{ExecutionID: e.ID, Limit: 1, RuleID: r.ID, BindingID: b.ID}
	actions, err := f.Actions(ctx, a, q)
	require.NoError(t, err)
	require.Len(t, actions, 1)
	retried, err := f.Retry(ctx, f.change(), e.ID, actions[0].ID)
	require.NoError(t, err)
	require.Equal(t, "READY", retried.Status)
	waits, err := f.Waits(ctx, a, q)
	require.NoError(t, err)
	require.Len(t, waits, 1)
	f.scope.revoked = true
	_, err = f.Run(ctx, input)
	require.ErrorIs(t, err, ErrDenied)
	f.scope.revoked = false
	input.Body = []byte(`{"tenant_id":"override"}`)
	_, err = f.Run(ctx, input)
	require.Error(t, err)
}

func TestRolloutBackoff(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	r, b := f.save(t, stop(ruleengine.Manual), Selector{})
	f.SetRollout(nil, nil)
	p := f.plan(t, r, b)
	_, err := f.Publish(ctx, p)
	require.ErrorIs(t, err, ErrDenied)
	f.SetRollout(func(id string) bool { return id == p.TenantID }, nil)
	task, err := f.Publish(ctx, p)
	require.NoError(t, err)
	release := f.advance(t, task.ReleaseID)
	q := workflow.Dispatch{
		TenantID: r.TenantID, RuleID: r.ID, BindingID: b.ID, VersionID: task.VersionID,
		Grant: release.Grant, BindingRevision: b.Revision, Deadline: f.now().Add(time.Minute), Kind: string(ruleengine.Notify),
	}
	until, err := f.Authorize(ctx, q)
	require.NoError(t, err)
	require.Equal(t, f.now().Add(time.Second), until)
	q.Kind = string(ruleengine.Sink)
	_, err = f.Authorize(ctx, q)
	require.ErrorIs(t, err, ErrDenied)
	f.SetRollout(nil, nil)
	_, err = f.Authorize(ctx, q)
	require.ErrorIs(t, err, ErrDenied)
	q.ReadOnly = true
	_, err = f.Authorize(ctx, q)
	require.NoError(t, err)
	q.TenantID = idgen.NewString()
	q.ReadOnly = false
	_, err = f.Authorize(ctx, q)
	require.ErrorIs(t, err, ErrDenied)
	_, err = f.Run(ctx, Trigger{Change: f.change(), RuleID: r.ID, Body: []byte("{}")})
	require.ErrorIs(t, err, ErrDenied)
	_, err = f.Recompute(ctx, f.change(), r.ID, b.ID, "occurrence")
	require.ErrorIs(t, err, ErrDenied)
	p.Change = f.change()
	p.Operation, p.Expected = "DISABLE", r.Revision
	disabled, err := f.Publish(ctx, p)
	require.NoError(t, err)
	require.Equal(t, "DISABLE", f.advance(t, disabled.ReleaseID).Operation)
}

func TestFiltered(t *testing.T) {
	visible := func(_ context.Context, n int) (bool, error) {
		if n == 4 {
			return false, ErrMissing
		}
		return n%2 == 0, nil
	}
	read := func(_ context.Context, q Query) ([]int, error) {
		var rows []int
		for i := q.Skip; i < min(q.Skip+q.Limit, 203); i++ {
			rows = append(rows, i)
		}
		return rows, nil
	}
	q := Query{Skip: 70, Limit: 3, Total: new(int64)}
	rows, err := filtered(t.Context(), q, read, visible)
	require.NoError(t, err)
	require.Equal(t, []int{142, 144, 146}, rows)
	require.Equal(t, int64(101), *q.Total)
}

func TestDeviceChecksAndDiagnostics(t *testing.T) {
	f := setup(t)
	f.devices()
	ctx := t.Context()
	def := stop(ruleengine.Property)
	def.Trigger.Fields = []string{"temperature"}
	def.Trigger.Primary = "temperature"
	r, b := f.save(t, def, Selector{ProductID: "model", Devices: []string{"A"}})
	p := f.plan(t, r, b)
	task, err := f.Publish(ctx, p)
	require.NoError(t, err)
	rel := f.advance(t, task.ReleaseID)
	a := f.store.actor
	sel := workflow.Selection{
		TenantID: a.TenantID, Kind: ruleengine.Property, Keys: def.Trigger.Fields, DeviceID: "A",
		ProductID: "model", At: f.now(), ModelVersion: 1,
	}
	rows, err := f.Select(ctx, sel)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	d := Diagnostic{RuleID: r.ID, BindingID: b.ID, VersionID: task.VersionID, DeviceID: "A", MaxRecords: 5}
	session, err := f.StartDiagnostic(ctx, f.change(), d, time.Minute)
	require.NoError(t, err)
	rows, err = f.Select(ctx, sel)
	require.NoError(t, err)
	require.True(t, rows[0].Diagnostic)
	checks, err := f.Diagnostics(ctx, Query{Actor: a, RuleID: r.ID, Limit: 2})
	require.NoError(t, err)
	require.Len(t, checks, 1)
	require.NoError(t, f.StopDiagnostic(ctx, f.change(), r.ID, session.ID))
	require.Empty(t, f.store.view.Diagnostics)
	q := workflow.Dispatch{
		TenantID: a.TenantID, RuleID: r.ID, BindingID: b.ID, BindingRevision: b.Revision, VersionID: task.VersionID,
		Members: rows[0].Members, Grant: rel.Grant, DeviceID: sel.DeviceID, ProductID: sel.ProductID,
		Kind: string(ruleengine.Notify), Deadline: f.now().Add(500 * time.Millisecond), ScopeRevision: 1,
	}
	until, err := f.Authorize(ctx, q)
	require.NoError(t, err)
	require.Equal(t, q.Deadline, until)
	proof := f.scope.proof
	f.scope.proof.Seq = 2
	_, err = f.Authorize(ctx, q)
	require.ErrorIs(t, err, ErrIncomplete)
	f.scope.proof = proof
	q.Members[0].MembershipSegmentID = idgen.NewString()
	_, err = f.Authorize(ctx, q)
	require.ErrorIs(t, err, ErrDenied)
	f.store.executions = []workflow.ExecutionView{
		{ID: "A", ObjectID: "A", ObjectType: "DEVICE"},
		{ID: "B", ObjectID: "A", ObjectType: "DEVICE", Restricted: true},
		{ID: "C", ObjectID: "C", ObjectType: "DEVICE"},
	}
	a.All = false
	executions, err := f.Executions(ctx, a, workflow.Query{Limit: 5})
	require.NoError(t, err)
	require.Len(t, executions, 1)
	require.Equal(t, "A", executions[0].ID)
	_, err = f.Execution(ctx, a, "B")
	require.Error(t, err)
	_, err = f.Executions(ctx, a, workflow.Query{ObjectID: "A", Limit: 3})
	require.NoError(t, err)
}

func TestAggregateCorrection(t *testing.T) {
	f := setup(t)
	f.devices()
	ctx := t.Context()
	def := stop(ruleengine.Aggregate)
	def.Trigger.Cron = ruleengine.CronSpec{Expression: "* * * * *", TimeZone: "UTC", TZDBVersion: "UTC"}
	def.Trigger.Aggregate = ruleengine.AggregateSpec{PropertyID: "temperature", Function: "LAST", Width: 10 * time.Second, MinSamples: 1}
	r, b := f.save(t, def, Selector{ProductID: "model", Devices: []string{"A"}})
	task, err := f.Publish(ctx, f.plan(t, r, b))
	require.NoError(t, err)
	f.advance(t, task.ReleaseID)
	require.Equal(t, []bool{true}, f.lines.schedules)
	corrected, err := f.Recompute(ctx, f.change(), r.ID, b.ID, idgen.NewString())
	require.NoError(t, err)
	changed, err := f.Differences(ctx, Query{ID: corrected.ID, Actor: f.store.actor, Limit: 1})
	require.NoError(t, err)
	require.Equal(t, int64(2), changed[0].Revision)
	require.Equal(t, ruleengine.Field{Type: ruleengine.Int}, aggregateField(ruleengine.Field{Type: ruleengine.Double, Unit: "℃"}, "COUNT"))
	require.Equal(t, ruleengine.Double, aggregateField(ruleengine.Field{Type: ruleengine.Int}, "SUM").Type)
}

func TestDraftScopeAndEditing(t *testing.T) {
	ctx := t.Context()
	f := setup(t)
	r, b := f.save(t, stop(ruleengine.Manual), Selector{Devices: []string{"A"}})
	restricted := f.store.actor
	restricted.All = false
	visible, err := f.GetRule(ctx, restricted, r.ID)
	require.NoError(t, err)
	require.Equal(t, r.ID, visible.ID)
	restricted.ID = "outsider"
	_, err = f.GetRule(ctx, restricted, r.ID)
	require.ErrorIs(t, err, ErrMissing)
	a := f.change()
	a.Expected = 1
	r.Description = "值班桌"
	update, err := f.SaveRule(ctx, a, r, nil)
	require.NoError(t, err)
	require.Equal(t, int64(2), update.Revision)
	_, err = f.SaveRule(ctx, f.change(), r, nil)
	require.ErrorIs(t, err, ErrConflict)
	b.DisplayName = "夜班"
	a.RequestID = ""
	updated, err := f.SaveBinding(ctx, a, b)
	require.NoError(t, err)
	require.Equal(t, int64(2), updated.Revision)
	invalid := updated
	invalid.Selector.Devices = []string{"A", "A"}
	_, err = f.SaveBinding(ctx, a, invalid)
	require.Error(t, err)
	a.Expected = 2
	require.NoError(t, f.DeleteBinding(ctx, a, r.ID, b.ID))
	require.NoError(t, f.DeleteRule(ctx, a, r.ID))
	_, err = f.GetRule(ctx, a.Actor, r.ID)
	require.ErrorIs(t, err, ErrMissing)
	tenants, err := f.Tenants(ctx, "", 10)
	require.NoError(t, err)
	require.Equal(t, []string{a.TenantID}, tenants)
	_, err = f.Tenants(ctx, "", 501)
	require.Error(t, err)
	n, err := f.References(ctx, a.TenantID, "SUB", r.ID, 1)
	require.NoError(t, err)
	require.Zero(t, n)
}

func TestIsolatedTrial(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	r, b := f.save(t, stop(ruleengine.Manual), Selector{})
	p := f.plan(t, r, b)
	task, err := f.Publish(ctx, p)
	require.NoError(t, err)
	f.advance(t, task.ReleaseID)
	now := f.now()
	in := ruleengine.Simulation{
		Start: now, End: now.Add(time.Minute),
		Samples: []ruleengine.Sample{{Arrival: now, Envelope: ruleengine.Envelope{Source: ruleengine.Manual, MID: idgen.NewString(), EventTime: now, ReceiveTime: now}}},
	}
	result, err := f.Test(ctx, p, in)
	require.NoError(t, err)
	require.Equal(t, "COMPLETE", result.Status)
	a, z, err := f.Compare(ctx, f.change(), r.ID, task.VersionID, "", in)
	require.NoError(t, err)
	require.Equal(t, a.Status, z.Status)
	require.Empty(t, f.store.executions)
	out, reason, err := f.TestScript(ctx, f.change(), r.ID, Script{Source: "return {}"}, []byte("{}"))
	require.NoError(t, err)
	require.JSONEq(t, "{}", string(out))
	require.Equal(t, "OK", reason)
	_, _, err = f.TestScript(ctx, f.change(), r.ID, Script{}, []byte("[]"))
	require.Error(t, err)
	_, err = f.ResolveScript(ctx, f.change(), r.ID, task.VersionID, "absent", "bad")
	require.ErrorIs(t, err, ErrMissing)
}
