package catalog

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// revise 发布同一策略的下一修订。
func (f *rig) revise(t *testing.T, p *Policy, edit func(*Policy)) Release {
	t.Helper()
	p.Change = f.change()
	p.Revision++
	p.Draft.Managed.Revision = p.Revision
	p.Grant.ID = idgen.NewString()
	edit(p)
	return f.release(t, *p)
}

func (f *rig) observe(t *testing.T, device string, at time.Time) (workflow.Binding, error) {
	t.Helper()
	rows, err := f.Select(t.Context(), workflow.Selection{
		Observe: true, TenantID: f.store.actor.TenantID, ProductID: "model", DeviceID: device,
		ObjectType: "DEVICE", ObjectID: device, Kind: ruleengine.Property, Keys: []string{"temperature"},
		ModelVersion: 1, At: at,
	})
	if err != nil {
		return workflow.Binding{}, err
	}
	require.Len(t, rows, 1)
	return rows[0], nil
}

func TestObservationSettlement(t *testing.T) {
	f := setup(t)
	f.devices()
	p := f.policy()
	p.Revision = 1
	initial := f.release(t, p)
	prior := f.now()
	b, err := f.observe(t, "A", prior)
	require.NoError(t, err)
	require.Nil(t, b.Settlement)
	require.False(t, b.Retired)

	// 只改 B。A 的旧观测在新版结算，B 的旧状态段已关闭。
	second := f.revise(t, &p, func(p *Policy) {
		p.Template.Overrides["B"] = Settings{Threshold: new(9.0), Recovery: new(0.0)}
	})
	f.store.clk.Advance(time.Millisecond)
	a, err := f.observe(t, "A", prior)
	require.NoError(t, err)
	require.Equal(t, initial.Version.ID, a.VersionID)
	require.Equal(t, second.Version.ID, a.Settlement.VersionID)
	require.Equal(t, a.StateEpoch, a.Settlement.StateEpoch)
	b, err = f.observe(t, "B", prior)
	require.NoError(t, err)
	require.Equal(t, initial.Version.ID, b.VersionID)
	require.Nil(t, b.Settlement)
	require.True(t, b.Retired)

	// 新修订的观测直接使用当前版本。
	a, err = f.observe(t, "A", f.now())
	require.NoError(t, err)
	require.Equal(t, second.Version.ID, a.VersionID)
	require.Nil(t, a.Settlement)

	// 连续两次兼容换版仍沿封口链找到当前出口。
	third := f.revise(t, &p, func(p *Policy) {
		p.Template.Overrides["B"] = Settings{Threshold: new(10.0), Recovery: new(0.0)}
	})
	f.store.clk.Advance(time.Millisecond)
	a, err = f.observe(t, "A", prior)
	require.NoError(t, err)
	require.Equal(t, third.Version.ID, a.Settlement.VersionID)
}

func TestObservationBrokenChain(t *testing.T) {
	for name, tc := range map[string]struct {
		alter   func(first, second *Release)
		retired bool
		err     error
	}{
		"撤权后重新授予": {alter: func(_, r *Release) { r.Grant.GrantEpoch++ }, retired: true},
		"后继未登记":   {alter: func(_, r *Release) { r.PreviousRevision = 0 }, err: ErrConflict},
		"生效点不连续": {
			alter: func(_, r *Release) { r.Items[0].From = r.Items[0].From.Add(time.Millisecond) }, err: ErrIncomplete,
		},
		"后继重复": {alter: func(first, r *Release) { first.PreviousRevision = r.PreviousRevision }, err: ErrIncomplete},
	} {
		t.Run(name, func(t *testing.T) {
			f := setup(t)
			f.devices()
			p := f.policy()
			p.Revision = 1
			f.release(t, p)
			prior := f.now()
			f.revise(t, &p, func(p *Policy) {
				p.Template.Overrides["B"] = Settings{Threshold: new(9.0), Recovery: new(0.0)}
			})
			f.store.clk.Advance(time.Millisecond)
			releases := f.store.view.Releases
			tc.alter(&releases[1], &releases[0])
			f.store.view.Generation++
			f.Wake(p.TenantID, 0)
			b, err := f.observe(t, "A", prior)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.retired, b.Retired)
			require.Nil(t, b.Settlement)
		})
	}
}
