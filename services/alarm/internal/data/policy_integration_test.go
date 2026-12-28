//go:build integration

package data_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

func testPolicies(t *testing.T, pg *pkgtest.Postgres) {
	f, _ := setup(t, pg)
	ctx, e := f.Context(t), f.Engine
	base := f.Definition()
	base.Spec.DeviceIDs = nil
	base.Overridable = []string{"threshold", "clear_threshold"}
	template := f.Publish(t, f.Create(t, biz.Template, base))
	b := idgen.NewString()
	child := f.Definition()
	child.TemplateID, child.TemplateRevision = template.ID, template.Active
	child.Spec = biz.Spec{
		DeviceIDs: []string{f.Device, b}, Overrides: []biz.Override{
			{DeviceID: b, Parameters: &biz.Parameters{Threshold: new(6.0), ClearThreshold: new(4.0)}},
		},
	}
	policy := f.Publish(t, f.Create(t, biz.Policy, child))
	config := f.Command(policy.ID, "policy", "read")
	deleteTemplate := biz.Edit{Kind: biz.Template, Expected: template.Revision, Delete: true}
	_, err := e.EditConfig(ctx, f.Command(template.ID, "template", "delete"), deleteTemplate)
	require.ErrorIs(t, err, biz.ErrInUse)
	change := biz.Edit{Kind: biz.Policy, Expected: policy.Revision, Update: func(v *biz.Definition) error {
		v.Spec.Overrides[0].Parameters.Threshold = new(7.0)
		return nil
	}}
	policy, err = e.EditConfig(ctx, f.Command(policy.ID, "policy", "update"), change)
	testutil.OK(t, err)
	for _, revision := range []int64{0, 1} {
		overrides, err := e.Overrides(ctx, config, revision)
		testutil.OK(t, err)
		require.Len(t, overrides, 1)
		require.Equal(t, float64(7-revision), *overrides[0].Parameters.Threshold)
	}
	preview, err := e.Preview(ctx, f.Command(policy.ID, "policy", "preview"))
	testutil.OK(t, err)
	require.Equal(t, int64(1), preview.Reset)
	policy = f.Publish(t, policy)
	require.Equal(t, int64(2), policy.Active)
	rollback := biz.Publication{Kind: biz.Policy, Expected: policy.Revision, Rollback: 1}
	_, err = e.Publish(ctx, f.Command(policy.ID, "policy", "rollback"), rollback)
	testutil.OK(t, err)
	f.Drain(t)
	restored, err := e.Overrides(ctx, config, 3)
	testutil.OK(t, err)
	require.Equal(t, child.Spec.Overrides, restored)
	q := listing.Query{Page: listing.Page{Limit: 20}}
	view, err := e.ConfigList(ctx, config, biz.Policy, q)
	testutil.OK(t, err)
	require.Len(t, view.Rows, 1)
	policy = view.Rows[0]
	disable := biz.Publication{Kind: biz.Policy, Expected: policy.Revision, Disable: true}
	_, err = e.Publish(ctx, f.Command(policy.ID, "policy", "disabled"), disable)
	testutil.OK(t, err)
	f.Drain(t)
	policy, err = e.GetConfig(ctx, config, biz.Policy)
	testutil.OK(t, err)
	remove := biz.Edit{Kind: biz.Policy, Expected: policy.Revision, Delete: true}
	_, err = e.EditConfig(ctx, f.Command(policy.ID, "policy", "delete"), remove)
	testutil.OK(t, err)
	_, err = e.EditConfig(ctx, f.Command(template.ID, "template", "delete"), deleteTemplate)
	testutil.OK(t, err)
}

func testControls(t *testing.T, pg *pkgtest.Postgres) {
	f, r := setup(t, pg)
	ctx, e := f.Context(t), f.Engine
	gateway := idgen.NewString()
	offline := f.Definition()
	offline.Spec = biz.Spec{
		Kind: biz.Offline, ProductID: f.Product, DeviceIDs: []string{gateway},
		Parameters: biz.Parameters{RaiseAfter: new(time.Minute)},
	}
	offline.Route, offline.NotifyClear = biz.Route{}, false
	parent := f.Publish(t, f.Create(t, biz.Policy, offline))
	raise, clearSignal := f.Signal(parent, 1, biz.Raise), f.Signal(parent, 2, biz.Clear)
	raise.Object.DeviceID, clearSignal.Object.DeviceID = gateway, gateway
	f.Apply(t, raise)
	clear(f.Managed)
	clear(f.Releases)
	d := f.Definition()
	d.Inhibition = &biz.Inhibition{ParentPolicyID: parent.ID, ParentDeviceID: gateway, ChildDeviceIDs: []string{f.Device}}
	p := f.Publish(t, f.Create(t, biz.Policy, d))
	q := biz.Definition{DisplayName: "巡检", Quiet: biz.Quiet{
		PolicyID: p.ID, DeviceIDs: []string{f.Device}, Levels: []int32{d.Level},
		Start: f.Clock.Now(), End: f.Clock.Now().Add(time.Hour), Reason: "现场检修",
	}}
	silence := f.Create(t, biz.Silence, q)
	result := f.Apply(t, f.Signal(p, 1, biz.Raise))
	f.Drain(t)
	cmd := f.Command(result.AlarmID, "alarm", "read")
	i, err := e.Alarm(ctx, cmd)
	testutil.OK(t, err)
	require.Equal(t, "INHIBITED", i.Disposition)
	require.Empty(t, notices(t, f, r))
	f.Apply(t, clearSignal)
	f.Clock.Advance(30 * time.Second)
	f.Drain(t)
	require.Empty(t, notices(t, f, r))
	remove := biz.Edit{Kind: biz.Silence, Expected: silence.Revision, Delete: true}
	_, err = e.EditConfig(ctx, f.Command(silence.ID, "silence", "revoke"), remove)
	testutil.OK(t, err)
	f.Clock.Advance(30 * time.Second)
	f.Drain(t)
	require.Len(t, notices(t, f, r), 1)
	i, err = e.Alarm(ctx, cmd)
	testutil.OK(t, err)
	require.Equal(t, biz.Allowed, i.Disposition)
	require.Equal(t, biz.Resumed, f.Changes[len(f.Changes)-1].Record.Change)
}

func testSchedules(t *testing.T, pg *pkgtest.Postgres) {
	f, _ := setup(t, pg)
	ctx, e := f.Context(t), f.Engine
	roster := biz.Definition{DisplayName: "全天", Roster: biz.Roster{
		TimeZone: "UTC", AnchorDate: "2026-12-07", Weeks: 1, Fallback: []string{f.User.ID},
	}}
	now := f.Clock.Now()
	group := f.Publish(t, f.Create(t, biz.OnCall, roster))
	users, revision, err := e.OnDuty(ctx, group.TenantID, group.ID, now)
	testutil.OK(t, err)
	require.Equal(t, int64(1), revision)
	require.Equal(t, roster.Roster.Fallback, users)
	next := idgen.NewString()
	op := biz.Edit{Kind: biz.OnCall, Expected: group.Revision, Update: func(out *biz.Definition) error {
		out.Roster.Fallback = []string{next}
		return nil
	}}
	f.Clock.Advance(time.Hour)
	group, err = e.EditConfig(ctx, f.Command(group.ID, "roster", "update"), op)
	testutil.OK(t, err)
	group = f.Publish(t, group)
	users, revision, err = e.OnDuty(ctx, group.TenantID, group.ID, now)
	testutil.OK(t, err)
	require.Equal(t, int64(1), revision)
	require.Equal(t, roster.Roster.Fallback, users)
	users, revision, err = e.OnDuty(ctx, group.TenantID, group.ID, f.Clock.Now())
	testutil.OK(t, err)
	require.Equal(t, int64(2), revision)
	require.Equal(t, []string{next}, users)
	_, _, err = e.OnDuty(ctx, group.TenantID, group.ID, now.Add(-time.Minute))
	require.ErrorIs(t, err, biz.ErrNotFound)
	_, _, err = e.OnDuty(ctx, group.TenantID, group.ID, now.Add(-91*24*time.Hour))
	require.ErrorIs(t, err, biz.ErrHistory)
}

// 覆盖数恰好达到契约上限时，草稿、幂等响应和发布修订仍指向同一份参数。
func testDefinitionParts(t *testing.T, pg *pkgtest.Postgres) {
	f, r := setup(t, pg)
	ctx, e := f.Context(t), f.Engine
	_, err := e.GetConfig(ctx, f.Command(idgen.NewString(), "policy", "read"), biz.Policy)
	require.ErrorIs(t, err, biz.ErrPolicyNotFound)
	d := f.Definition()
	d.Spec.DeviceIDs = nil
	for i := range 500 {
		id := idgen.NewString()
		d.Spec.DeviceIDs = append(d.Spec.DeviceIDs, id)
		d.Spec.Overrides = append(d.Spec.Overrides, biz.Override{
			DeviceID: id, Parameters: &biz.Parameters{
				Threshold: new(9.0 + float64(i)), ClearThreshold: new(2.0), RaiseAfter: new(time.Minute),
			},
		})
	}
	body, err := biz.Snapshot(d)
	testutil.OK(t, err)
	require.Greater(t, len(body), 64<<10)
	v := f.Publish(t, f.Create(t, biz.Policy, d))
	require.Len(t, v.Spec.Overrides, 500)
	cmd := f.Command(v.ID, "policy", "read")
	old, err := e.Overrides(ctx, cmd, 1)
	testutil.OK(t, err)
	require.ElementsMatch(t, d.Spec.Overrides, old)
	f.SecurityDenied = true
	view, err := e.ConfigList(ctx, cmd, biz.Policy, listing.Query{Page: listing.Page{Limit: 2}})
	testutil.OK(t, err)
	require.Len(t, view.Rows, 1)
	require.Equal(t, v.ID, view.Rows[0].ID)
	bad := biz.Edit{Kind: biz.Policy, Expected: v.Revision, Update: func(v *biz.Definition) error {
		v.Spec.Overrides = append(v.Spec.Overrides, v.Spec.Overrides[0])
		return nil
	}}
	_, err = e.EditConfig(ctx, f.Command(v.ID, "policy", "update"), bad)
	require.ErrorIs(t, err, biz.ErrPolicy)
	edit := bad
	edit.Update = func(v *biz.Definition) error {
		v.Spec.Overrides = v.Spec.Overrides[:1]
		v.Spec.DeviceIDs = v.Spec.DeviceIDs[:1]
		return nil
	}
	_, err = e.EditConfig(ctx, f.Command(v.ID, "policy", "update"), edit)
	testutil.OK(t, err)
	current, err := e.Overrides(ctx, cmd, 0)
	testutil.OK(t, err)
	require.Len(t, current, 1)
	previous, err := e.Overrides(ctx, cmd, 1)
	testutil.OK(t, err)
	require.Equal(t, old, previous)
	var parts int64
	err = r.InTx(ctx, v.TenantID, func(ctx context.Context) error {
		return r.App.Conn(ctx).Table("alarm_definition_part").Where("tenant_id=? AND owner_id=?", v.TenantID, v.ID).
			Count(&parts).Error
	})
	testutil.OK(t, err)
	require.Zero(t, parts)
}
