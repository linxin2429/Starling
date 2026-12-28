package catalog

import (
	"context"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func TestFrozenScriptOnly(t *testing.T) {
	f := setup(t)
	d := Draft{Definition: stop(ruleengine.Manual)}
	d.Definition.Nodes = append(
		d.Definition.Nodes,
		ruleengine.Node{ID: "normalize", Transform: &ruleengine.Transform{}},
	)
	scripts := []Script{{NodeID: "normalize", Source: "return {}"}}
	require.NoError(t, scriptDigests(&d, scripts))
	hash := scripts[0].Digest
	require.Len(t, hash, 64)
	require.Equal(t, hash, d.Scripts["normalize"])
	require.Error(t, scriptDigests(&d, []Script{{NodeID: "done", Source: "return {}"}}))
	require.Error(t, scriptDigests(&d, []Script{scripts[0], scripts[0]}))
	require.Error(t, scriptDigests(&d, []Script{{NodeID: "normalize", Source: strings.Repeat(" ", (128<<10)+1)}}))
	require.ErrorIs(t, scriptDigests(&d, make([]Script, 65)), ErrBudget)
	ctx := t.Context()
	rule, version := idgen.NewString(), idgen.NewString()
	resolve := func() (string, error) { return f.ResolveScript(ctx, f.change(), rule, version, "normalize", hash) }
	_, err := resolve()
	require.ErrorIs(t, err, ErrMissing)
	rel := Release{
		Version:     Version{Stamp: Stamp{ID: version}, RuleID: rule, Spec: Spec{Draft: d}},
		State:       "COMMITTED",
		EffectiveAt: f.now(),
	}
	f.store.view.Releases = []Release{rel}
	_, err = resolve()
	require.ErrorIs(t, err, ErrMissing)
	d.Definition.Nodes[1].Transform.Digest = hash
	f.store.view.Releases[0].State = "PREPARING"
	_, err = resolve()
	require.ErrorIs(t, err, ErrMissing)
	f.store.view.Releases[0].State = "COMMITTED"
	f.store.view.Releases[0].EffectiveAt = f.now().Add(time.Second)
	_, err = resolve()
	require.ErrorIs(t, err, ErrMissing)
	f.store.clk.Advance(time.Second)
	raw, err := resolve()
	require.NoError(t, err)
	require.Equal(t, scripts[0].Source, raw)
	require.Equal(t, 1, f.store.audit)
	f.store.view.Releases[0].Version.Spec.Draft.Managed.PolicyID = "system"
	_, err = resolve()
	require.ErrorIs(t, err, ErrMissing)
}

type departmentAccess struct{ Access }

func (a departmentAccess) Check(ctx context.Context, tenant string, batch []Check) ([]workflow.Grant, Lease, error) {
	out, lease, err := a.Access.Check(ctx, tenant, batch)
	for i := range out {
		out[i].OrgTreeVersion = 8
		out[i].DataScope = 3
		out[i].DepartmentIDs = []string{"team"}
	}
	return out, lease, err
}

func TestGrantBoundaries(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	f.access = departmentAccess{f.scope}
	a := f.store.actor
	a.Scope = 3
	a.Departments = []string{"team"}
	got, err := f.RefreshActor(ctx, a, "device:device:read")
	require.NoError(t, err)
	require.EqualValues(t, 8, got.OrgTreeVersion)
	a.Direct = false
	_, err = f.RefreshActor(ctx, a, "device:device:read")
	require.ErrorIs(t, err, ErrDenied)
	a.Direct = true
	a.Departments = []string{"other"}
	_, err = f.RefreshActor(ctx, a, "device:device:read")
	require.ErrorIs(t, err, ErrDenied)
	f.access = &dispatchAccess{Access: f.scope, lease: testLease(false)}
	_, err = f.RefreshActor(ctx, a, "device:device:read")
	require.Equal(t, errorx.ReasonUnavailable, errorx.ReasonOf(err))
	err = f.permit(ctx, a.TenantID, []workflow.Binding{{Grant: workflow.Grant{ID: "g"}}})
	require.Equal(t, errorx.ReasonUnavailable, errorx.ReasonOf(err))
	f.scope.revoked = true
	_, err = f.RefreshActor(ctx, a, "device:device:read")
	require.ErrorIs(t, err, ErrDenied)
}

func TestReplayAfterWhitelistRemoval(t *testing.T) {
	ctx := t.Context()
	f := setup(t)
	app := idgen.NewString()
	r, b := f.save(t, stop(ruleengine.Webhook), Selector{Apps: []string{app}})
	task, err := f.Publish(ctx, f.plan(t, r, b))
	require.NoError(t, err)
	f.advance(t, task.ReleaseID)
	in := Trigger{Change: f.change(), RuleID: r.ID, SourceEventID: uuid.NewV4().String(), Body: []byte("{}")}
	in.Type, in.ID, in.AccessKey, in.AppRevision = "APP", app, "key", 1
	_, err = f.Run(ctx, in)
	require.NoError(t, err)
	require.Len(t, f.store.executions, 1)
	f.store.view.Releases[0].Items[0].Binding.Selector.Apps = []string{idgen.NewString()}
	f.store.view.Generation++
	f.Wake(in.TenantID, 0)
	_, err = f.Run(ctx, in)
	require.ErrorIs(t, err, ErrMissing)
	require.Len(t, f.store.executions, 1)
}

func TestDelayedExitCancellation(t *testing.T) {
	f := setup(t)
	f.devices()
	ctx := t.Context()
	v, err := f.load(ctx, f.store.actor.TenantID, true, true)
	require.NoError(t, err)
	b := Binding{RuleID: "rule", Stamp: Stamp{ID: "source", Revision: 1}, Selector: Selector{Devices: []string{"A"}}}
	source := f.store.view.Segments[0]
	item := &Item{
		Binding: b,
		Enabled: true,
		Bands:   map[string]Band{"": {ID: "prior", Since: f.now().Add(-time.Minute)}},
	}
	v.entries = []entry{{item: item, release: &Release{Stamp: Stamp{ID: "released"}}}}
	seed := Seed{
		ID:        idgen.NewString(),
		ObjectID:  "A",
		BindingID: b.ID,
		SegmentID: source.ID,
		Cancel:    true,
		At:        f.now().Add(time.Second),
		ReleaseID: "released",
	}
	entries := v.previousSeed(seed)
	require.Len(t, entries, 1)
	require.Equal(t, source.ID, entries[0].StateEpoch)
	f.store.seeds = []Seed{seed}
	require.NoError(t, f.activateSeed(ctx, v, seed))
	require.Equal(t, []bool{false}, f.lines.schedules)
	require.NoError(t, f.activateSeed(ctx, v, seed))
	require.Len(t, f.lines.schedules, 1)
	seed.SegmentID = "rejoined"
	f.store.seeds = []Seed{seed}
	require.NoError(t, f.activateSeed(ctx, v, seed))
	require.Len(t, f.lines.schedules, 1)
	require.Empty(t, f.store.seeds)
	seed.SegmentID, seed.ReleaseID = source.ID, "older-release"
	require.Empty(t, v.previousSeed(seed))
	out := workflow.Binding{Definition: ruleengine.Definition{Nodes: []ruleengine.Node{
		{ID: "command", Action: &ruleengine.Action{Kind: ruleengine.InvokeService, Target: "B"}},
	}}}
	spec := Spec{
		DeviceProducts: map[string]string{"A": "model", "B": "model"},
		Models:         map[string]Model{"model": f.scope.model},
	}
	require.NoError(t, v.dependencies(&out, b, spec, f.now()))
	require.Equal(t, "DEPENDENCY", out.Members[0].Role)
	require.Equal(t, "TARGET", out.Members[1].Role)
	require.Equal(t, source.ID, out.StateEpoch)
	spec.DeviceProducts["A"] = "moved"
	require.ErrorIs(t, v.dependencies(&out, b, spec, f.now()), ErrIncomplete)
}
