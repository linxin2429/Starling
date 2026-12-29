package catalog

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// scheduleBinding 模拟切换表已经提交，目录代次只在提交时推进。实际生效时仅虚拟时钟变化。
func scheduleBinding(t *testing.T, f *rig, old Release, when time.Time, s Selector, enabled bool) Release {
	t.Helper()
	snap := &f.store.view
	snap.Releases = slices.Clone(snap.Releases)
	i := slices.IndexFunc(snap.Releases, func(r Release) bool { return r.ID == old.ID })
	require.GreaterOrEqual(t, i, 0)
	prev := &snap.Releases[i]
	prev.Items = slices.Clone(prev.Items)
	prev.Items[0].Until = when
	next := old
	next.ID, next.Grant.ID, next.Version.ID = idgen.NewString(), idgen.NewString(), idgen.NewString()
	next.EffectiveAt = when
	next.Items = slices.Clone(old.Items)
	next.Items[0].From, next.Items[0].Until, next.Items[0].Enabled = when, time.Time{}, enabled
	next.Items[0].Binding.Selector = s
	next.Items[0].Binding.Revision++
	snap.Releases = append([]Release{next}, snap.Releases...)
	snap.LastCutover = later(snap.LastCutover, when)
	snap.Generation++
	f.Wake(snap.TenantID, 0)
	return next
}

func authorizedSignal(t *testing.T) (*rig, Release, workflow.Dispatch) {
	t.Helper()
	f := setup(t)
	f.devices()
	r := f.release(t, f.policy())
	q := f.original(r, "signal", "A")
	f.lines.actions = map[string]workflow.Dispatch{q.ActionID: q}
	return f, r, q
}

func checkSignal(t *testing.T, f *rig, q workflow.Dispatch) bool {
	t.Helper()
	rows, err := f.CheckMembers(t.Context(), q.TenantID, q.DestinationID, q.TargetRevision,
		[]string{q.DeviceID}, []string{q.ActionID})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	return rows[0].Allowed
}

func TestDispatchChecksEveryCommittedSelection(t *testing.T) {
	for _, tc := range []struct {
		name             string
		selector         Selector
		enabled, allowed bool
	}{
		{name: "兼容改版", selector: Selector{Devices: []string{"A"}}, enabled: true, allowed: true},
		{name: "原设备移出范围", selector: Selector{Devices: []string{"B"}}, enabled: true},
		{name: "产品不匹配", selector: Selector{ProductID: "other"}, enabled: true},
		{name: "停用", selector: Selector{All: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, first, q := authorizedSignal(t)
			next := f.now().Add(100 * time.Millisecond)
			middle := scheduleBinding(t, f, first, next, tc.selector, tc.enabled)
			check := func() {
				t.Helper()
				until, err := f.Authorize(t.Context(), q)
				if tc.allowed {
					require.NoError(t, err)
					if f.now().Before(next) {
						require.Equal(t, next, until)
					}
				} else {
					require.ErrorIs(t, err, ErrDenied)
				}
				require.Equal(t, tc.allowed, checkSignal(t, f, q))
			}
			check()
			last := scheduleBinding(t, f, middle, next.Add(time.Second), first.Items[0].Binding.Selector, true)
			check()
			f.store.clk.Set(last.EffectiveAt)
			check()
			// 重新授权后的新发布不应被早于它的停用所影响。
			_, err := f.Authorize(t.Context(), f.original(last, "fresh", "A"))
			require.NoError(t, err)
		})
	}
}

func TestWebhookAppCannotReturnToOldIntent(t *testing.T) {
	f := setup(t)
	app := idgen.NewString()
	r, b := f.save(t, stop(ruleengine.Webhook), Selector{Apps: []string{app}})
	task, err := f.Publish(t.Context(), f.plan(t, r, b))
	require.NoError(t, err)
	first := f.advance(t, task.ReleaseID)
	q := workflow.Dispatch{
		TenantID: r.TenantID, RuleID: r.ID, BindingID: b.ID, VersionID: first.Version.ID,
		BindingRevision: b.Revision, Grant: first.Grant, ActorID: app, AccessKeyRef: "ref", AppRevision: 1,
		Initiator: workflow.Grant{AuthorizerID: app}, SourceKind: string(ruleengine.Webhook),
		Deadline: f.now().Add(time.Hour), Kind: string(ruleengine.Notify),
	}
	_, err = f.Authorize(t.Context(), q)
	require.NoError(t, err)
	t1 := f.now().Add(time.Second)
	middle := scheduleBinding(t, f, first, t1, Selector{Apps: []string{idgen.NewString()}}, true)
	_, err = f.Authorize(t.Context(), q)
	require.ErrorIs(t, err, ErrDenied)
	last := scheduleBinding(t, f, middle, t1.Add(time.Second), b.Selector, true)
	f.store.clk.Set(last.EffectiveAt)
	_, err = f.Authorize(t.Context(), q)
	require.ErrorIs(t, err, ErrDenied)
}

type dispatchAccess struct {
	Access
	advance func()
	lease   Lease
	checks  []Check
}

func (a *dispatchAccess) Check(ctx context.Context, t string, checks []Check) ([]workflow.Grant, Lease, error) {
	grants, lease, err := a.Access.Check(ctx, t, checks)
	a.checks = checks
	if a.lease != nil {
		lease = a.lease
	}
	return grants, lease, err
}

func (a *dispatchAccess) Verify(ctx context.Context, t string, ids, groups []string) (Proof, error) {
	if a.advance != nil {
		a.advance()
	}
	return a.Access.Verify(ctx, t, ids, groups)
}

func TestDispatchCutoverDuringStrongRead(t *testing.T) {
	f, r, q := authorizedSignal(t)
	cut := f.now().Add(100 * time.Millisecond)
	next := scheduleBinding(t, f, r, cut, r.Items[0].Binding.Selector, true)
	access := &dispatchAccess{Access: f.access, advance: func() { f.store.clk.Set(cut) }}
	f.access = access
	until, err := f.Authorize(t.Context(), q)
	require.True(t, errorx.IsCode(err, errorx.CodeUnavailable))
	require.Zero(t, until)
	require.Len(t, access.checks, 1)
	until, err = f.Authorize(t.Context(), q)
	require.NoError(t, err)
	require.Equal(t, cut.Add(time.Second), until)
	require.Len(t, access.checks, 2)
	require.Equal(t, q.Grant.ID, access.checks[0].Grant.ID)
	require.Equal(t, next.Grant.ID, access.checks[1].Grant.ID)
	access.lease = testLease(false)
	_, err = f.Authorize(t.Context(), q)
	require.True(t, errorx.IsCode(err, errorx.CodeUnavailable))
	f.scope.revoked = true
	_, err = f.Authorize(t.Context(), q)
	require.ErrorIs(t, err, ErrDenied)
}

func TestIncidentChecksPendingAncestorAndCutover(t *testing.T) {
	f, r, q := authorizedSignal(t)
	parent := f.original(r, "parent", "B")
	q.Ancestors = []workflow.Dispatch{parent}
	f.lines.actions[q.ActionID] = q
	// A 始终可见，B 在父动作中属于源设备，收窄后不能复用子动作授权。
	t1 := f.now().Add(time.Second)
	middle := scheduleBinding(t, f, r, t1, Selector{Devices: []string{"A"}}, true)
	require.False(t, checkSignal(t, f, q))
	last := scheduleBinding(t, f, middle, t1.Add(time.Second), r.Items[0].Binding.Selector, true)
	f.store.clk.Set(last.EffectiveAt)
	require.False(t, checkSignal(t, f, q))
	q.Ancestors = nil
	f.lines.actions[q.ActionID] = q
	require.True(t, checkSignal(t, f, q))
	cut := f.now().Add(100 * time.Millisecond)
	scheduleBinding(t, f, last, cut, last.Items[0].Binding.Selector, true)
	f.access = &dispatchAccess{Access: f.access, advance: func() { f.store.clk.Set(cut) }}
	_, err := f.CheckMembers(t.Context(), q.TenantID, q.DestinationID, q.TargetRevision,
		[]string{q.DeviceID}, []string{q.ActionID})
	require.ErrorIs(t, err, ErrIncomplete)
	require.True(t, checkSignal(t, f, q))
}

func TestDispatchRefusesUnprovenHistory(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*view)
	}{
		{name: "缺少换版区间", mutate: func(v *view) { v.entries[0].item.From = v.entries[0].item.From.Add(time.Millisecond) }},
		{name: "后继提前生效", mutate: func(v *view) { v.entries[0].item.From = v.entries[0].item.From.Add(-time.Millisecond) }},
		{name: "后继属于同任务其他绑定", mutate: func(v *view) { v.entries[0].item.Binding.ID = idgen.NewString() }},
		{name: "原发布重复出现", mutate: func(v *view) { v.entries = append(v.entries, v.entries[1]) }},
		{name: "区间为空", mutate: func(v *view) { v.entries[1].item.Until = v.entries[1].item.From }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, r, q := authorizedSignal(t)
			scheduleBinding(t, f, r, f.now().Add(time.Second), r.Items[0].Binding.Selector, true)
			v, err := buildView(t.Context(), f.store.view, f.engine)
			require.NoError(t, err)
			tc.mutate(v)
			_, err = v.dispatchPath(q, f.now())
			require.ErrorIs(t, err, ErrIncomplete)
		})
	}
}

type pendingGroups struct {
	Access
	missing, shifted bool
	sizes            []int
}

func (a *pendingGroups) Verify(ctx context.Context, tenant string, ids, groups []string) (Proof, error) {
	proof, err := a.Access.Verify(ctx, tenant, ids, groups)
	if err != nil {
		return Proof{}, err
	}
	a.sizes = append(a.sizes, len(groups))
	proof.Groups = map[string]Metadata{}
	proof.Membership = map[string]map[string]bool{"A": {}}
	for _, g := range groups {
		proof.Groups[g] = Metadata{}
		proof.Membership["A"][g] = !a.missing || len(groups) > 1
	}
	if a.shifted && len(groups) == 1 {
		proof.Seq++
	}
	return proof, nil
}

func TestPendingGroupsShareScopeWatermark(t *testing.T) {
	f, r, q := authorizedSignal(t)
	access := &pendingGroups{Access: f.access}
	f.access = access
	groups := make([]string, 33)
	when := f.now().Add(-time.Hour)
	for i := range groups {
		g := idgen.NewString()
		groups[i] = g
		f.store.view.Segments = append(f.store.view.Segments,
			Segment{ID: idgen.NewString(), Key: groupKey(g), From: when},
			Segment{ID: idgen.NewString(), Key: Key{Kind: members, Parent: g, ID: "A"}, From: when},
		)
	}
	slices.Sort(groups)
	first := scheduleBinding(t, f, r, f.now().Add(time.Second), Selector{Groups: groups[:32]}, true)
	scheduleBinding(t, f, first, f.now().Add(2*time.Second), Selector{Groups: groups[32:]}, true)
	_, err := f.Authorize(t.Context(), q)
	require.NoError(t, err)
	require.Equal(t, []int{32, 1}, access.sizes)
	require.True(t, checkSignal(t, f, q))
	access.missing = true
	_, err = f.Authorize(t.Context(), q)
	require.ErrorIs(t, err, ErrDenied)
	require.False(t, checkSignal(t, f, q))
	access.missing, access.shifted = false, true
	_, err = f.Authorize(t.Context(), q)
	require.ErrorIs(t, err, ErrIncomplete)
}

func TestDispatchRequiresAllOriginalMembers(t *testing.T) {
	f, _, q := authorizedSignal(t)
	b := f.store.view.Segments[1]
	target := workflow.Member{Role: "TARGET", DeviceID: "B", ProductID: "model", MembershipSegmentID: b.ID}
	q.Members = append(q.Members, target)
	_, err := f.Authorize(t.Context(), q)
	require.NoError(t, err)
	f.scope.proof.Active["B"] = Metadata{Disabled: true, ProductID: "model"}
	_, err = f.Authorize(t.Context(), q)
	require.ErrorIs(t, err, ErrDenied)
	f.scope.proof.Active["B"] = b.Data
	q.Members = q.Members[1:]
	_, err = f.Authorize(t.Context(), q)
	require.ErrorIs(t, err, ErrDenied)
}

func TestInvalidationWhileReadingScope(t *testing.T) {
	f, _, q := authorizedSignal(t)
	f.access = &dispatchAccess{Access: f.access, advance: func() { f.Wake(q.TenantID, f.scope.proof.Seq+1) }}
	_, err := f.Authorize(t.Context(), q)
	require.ErrorIs(t, err, ErrIncomplete)
	_, err = f.CheckMembers(t.Context(), q.TenantID, q.DestinationID, q.TargetRevision,
		[]string{q.DeviceID}, []string{q.ActionID})
	require.ErrorIs(t, err, ErrIncomplete)
	f.access = f.scope
	_, err = f.Authorize(t.Context(), q)
	require.NoError(t, err)
	require.True(t, checkSignal(t, f, q))
}

func TestPendingDependencyRejoin(t *testing.T) {
	f, r, q := authorizedSignal(t)
	snap := &f.store.view
	cut := f.now().Add(time.Second)
	initial := snap.Segments[1]
	snap.Segments = slices.Clone(snap.Segments)
	snap.Segments[1].Until = cut
	rejoined := initial
	rejoined.ID, rejoined.From, rejoined.Data.Since = idgen.NewString(), cut, cut
	snap.Segments = append(snap.Segments, rejoined)
	snap.LastCutover = cut
	snap.Generation++
	f.Wake(q.TenantID, snap.ScopeSeq)
	q.Members = append(q.Members, member("DEPENDENCY", r.Items[0].Binding, initial, f.scope.model))
	f.lines.actions[q.ActionID] = q
	for _, when := range []time.Time{f.now(), cut} {
		f.store.clk.Set(when)
		_, err := f.Authorize(t.Context(), q)
		require.ErrorIs(t, err, ErrDenied)
		require.False(t, checkSignal(t, f, q))
	}
}

type riskAccess struct {
	Access
	risk Risk
}

func (a *riskAccess) Command(context.Context, string, Model, ruleengine.Action) (Risk, error) {
	return a.risk, nil
}

func TestDispatchUsesFrozenRisk(t *testing.T) {
	f := setup(t)
	access := &riskAccess{Access: f.scope, risk: Risk{Revision: 1}}
	f.access = access
	d := workflow.Dispatch{
		TenantID: f.store.actor.TenantID, DeviceID: "A", ProductID: "first",
		Kind: string(ruleengine.SetProperty), DestinationID: "B", NodeID: "set",
	}
	action := &ruleengine.Action{Kind: ruleengine.SetProperty, Target: "B"}
	spec := Spec{
		DeviceProducts: map[string]string{"B": "other"}, Models: map[string]Model{"other": {}},
		Risks: map[string]Risk{"set/other": access.risk},
	}
	spec.Draft.Definition.Nodes = []ruleengine.Node{{ID: "else"}, {ID: "set", Action: action}}
	check := func() error { return f.verifyRisk(t.Context(), d, spec) }
	require.NoError(t, check())
	access.risk.Revision++
	require.ErrorIs(t, check(), ErrDenied)
	action.Target = "C"
	require.ErrorIs(t, check(), ErrDenied)
	d.DestinationID = "A"
	require.ErrorIs(t, check(), ErrDenied)
	d.DestinationID, d.NodeID = "B", "unknown"
	require.ErrorIs(t, check(), ErrDenied)
}
