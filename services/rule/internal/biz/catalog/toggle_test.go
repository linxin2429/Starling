package catalog

import (
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func (f *rig) controller(t *testing.T, r Release, b Binding, kind ruleengine.ActionKind) workflow.Dispatch {
	t.Helper()
	a := f.store.actor
	a.ID = idgen.NewString()
	now := f.now()
	id := stamp(a, now)
	source := Binding{Stamp: stamp(a, now), RuleID: id.ID}
	def := stop(ruleengine.Manual)
	action := ruleengine.Action{
		Kind: kind, Target: b.RuleID, BindingID: b.ID, VersionID: r.Version.ID, Revision: b.Revision,
	}
	def.Nodes = []ruleengine.Node{{ID: "done", Version: 1, Action: &action}}
	v, err := f.load(t.Context(), a.TenantID, false, true)
	require.NoError(t, err)
	rule := Rule{Stamp: id, Draft: Draft{Definition: def}}
	spec, err := f.resolve(t.Context(), v, rule, []Binding{source})
	require.NoError(t, err)
	_, diags := compile(t.Context(), rule.ID, spec, ruleengine.Runtime{})
	require.Empty(t, diags)
	grant, err := f.direct(t.Context(), a, permissions(rule.Draft, []Binding{source}, "PUBLISH"))
	require.NoError(t, err)
	release := Release{
		Stamp: stamp(a, now), State: "COMMITTED", EffectiveAt: now, Grant: grant,
		Version: Version{Stamp: stamp(a, now), RuleID: id.ID, Spec: spec},
		Items:   []Item{{Enabled: true, From: now, Binding: source}},
	}
	f.store.view.Releases = append(f.store.view.Releases, release)
	f.store.view.Generation++
	f.Wake(a.TenantID, 0)
	return workflow.Dispatch{
		TenantID: a.TenantID, RuleID: id.ID, VersionID: release.Version.ID, BindingID: source.ID,
		BindingRevision: source.Revision, Kind: string(kind), Grant: grant, NodeID: "done", DestinationID: b.RuleID,
		TargetRevision: b.Revision, ActionID: idgen.NewString(), RequestID: uuid.NewV4().String(),
		Payload: []byte("must-be-absent"), Deadline: now.Add(time.Hour),
	}
}

func TestToggleRespectsTargetGrant(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	target, b := f.save(t, stop(ruleengine.Manual), Selector{})
	task, err := f.Publish(ctx, f.plan(t, target, b))
	require.NoError(t, err)
	initial := f.advance(t, task.ReleaseID)
	disable := f.controller(t, initial, b, ruleengine.DisableScene)
	issued, err := f.Toggle(ctx, disable, false)
	require.NoError(t, err)
	require.Equal(t, "ACCEPTED", issued.Status)
	issuedAgain, err := f.Toggle(ctx, disable, false)
	require.NoError(t, err)
	require.Equal(t, issued, issuedAgain)
	stopped := f.advance(t, f.store.view.Releases[0].ID)
	require.NotNil(t, stopped.Control.Origin)
	require.Empty(t, stopped.Control.Origin.Payload)
	require.False(t, stopped.Items[0].Enabled)
	require.Equal(t, initial.Grant, stopped.Control.Resume[b.ID])
	result, err := f.Toggle(ctx, disable, false)
	require.NoError(t, err)
	require.Equal(t, "SUCCEEDED", result.Status)
	require.Equal(t, issued.DownstreamID, result.DownstreamID)
	enable := f.controller(t, stopped, b, ruleengine.EnableScene)
	enable.Ancestors = []workflow.Dispatch{disable}
	_, err = f.Toggle(ctx, enable, true)
	require.NoError(t, err)
	next := f.store.view.Releases[0]
	require.Empty(t, next.Control.Origin.Ancestors[0].Payload)
	f.scope.revoked = true
	_, err = f.Prepare(ctx, next.TenantID, next.ID)
	require.ErrorIs(t, err, ErrDenied)
	f.scope.revoked = false
	ready, err := f.Prepare(ctx, next.TenantID, next.ID)
	require.NoError(t, err)
	f.store.clk.Set(f.now().Add(time.Second))
	retry, err := f.Apply(ctx, ready, Checkpoint{})
	require.NoError(t, err)
	require.False(t, retry.Done)
	require.NotEmpty(t, retry.RetryAt)
	active := f.advance(t, next.ID)
	require.True(t, active.Items[0].Enabled)
	require.Equal(t, initial.Grant, active.Grant)
	require.NotEqual(t, enable.Grant.AuthorizerID, active.Grant.AuthorizerID)
	require.Equal(t, initial.Version.Digest, active.Version.Digest)
	disable.ActionID, disable.RequestID = idgen.NewString(), uuid.NewV4().String()
	_, err = f.Toggle(ctx, disable, false)
	require.ErrorIs(t, err, ErrConflict)
}

func TestToggleNoOpAndRejections(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	target, b := f.save(t, stop(ruleengine.Manual), Selector{})
	task, err := f.Publish(ctx, f.plan(t, target, b))
	require.NoError(t, err)
	initial := f.advance(t, task.ReleaseID)
	q := f.controller(t, initial, b, ruleengine.EnableScene)
	n := len(f.store.tasks)
	result, err := f.Toggle(ctx, q, true)
	require.NoError(t, err)
	require.Equal(t, "SUCCEEDED", result.Status)
	require.Len(t, f.store.tasks, n)
	q.RequestID = uuid.NewV4().String()
	_, err = f.Toggle(ctx, q, false)
	require.ErrorIs(t, err, ErrDenied)
	q.NodeID = "other"
	_, err = f.Toggle(ctx, q, true)
	require.ErrorIs(t, err, ErrDenied)
	q.NodeID = "done"
	q.Grant.AuthorizerID = idgen.NewString()
	_, err = f.Toggle(ctx, q, true)
	require.ErrorIs(t, err, ErrDenied)
	q.Deadline = f.now()
	_, err = f.Toggle(ctx, q, true)
	require.ErrorIs(t, err, ErrDenied)
	task.State, task.Failure = "CANCELED", "CANCELED"
	require.Equal(t, "FAILED", toggleResult(task, f.now()).Status)
}
