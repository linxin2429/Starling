package catalog

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func TestPublicationDeferralDeadline(t *testing.T) {
	f := setup(t)
	now := f.now()
	at, err := f.DeferPublication(now.Add(-5*time.Minute + time.Millisecond))
	require.NoError(t, err)
	require.Equal(t, now.Add(time.Millisecond), at)
	_, err = f.DeferPublication(now.Add(-5 * time.Minute))
	require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
}

func TestIncompatibleReplicaCannotSync(t *testing.T) {
	for _, state := range []string{"PREPARING", "COMMITTED"} {
		t.Run(state, func(t *testing.T) {
			f := setup(t)
			ctx := t.Context()
			tenant := f.store.actor.TenantID
			require.NoError(t, f.Refresh(ctx, tenant))
			f.store.view.Generation++
			f.store.view.Ready = true
			f.store.view.Releases = []Release{{
				Stamp: Stamp{ID: "r", TenantID: tenant}, State: state,
				Version: Version{Spec: Spec{Draft: secondDraft()}},
			}}
			before := f.store.view.Mark
			f.Wake(tenant, before.Generation)
			err := f.Refresh(ctx, tenant)
			require.Error(t, err)
			require.Equal(t, before, f.store.view.Mark, "领租、更新水位或续签覆盖之前必须先核对能力")
			require.Empty(t, f.store.seeds)
			require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
			engine := workflow.New(workflow.Dependencies{
				Clock: f.clock, Catalog: f.Catalog, Internal: func(string) bool { return true },
			})
			o := workflow.Occurrence{TenantID: tenant, Deadline: f.now().Add(time.Minute)}
			o.Grant.ID = "grant"
			err = engine.RecheckOccurrence(ctx, o)
			require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err), "不能让更正任务进入失败终态")
		})
	}
}

func TestAdvancedAdmitBeforeCover(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	d := secondDraft()
	d.Definition.Nodes = append(d.Definition.Nodes, ruleengine.Node{
		ID: "start", Version: 1, Action: &ruleengine.Action{Kind: ruleengine.Delay, Delay: time.Second, Next: "done"},
	})
	d.Definition.EntryID = "start"
	s := f.store.view
	s.Releases = []Release{{Stamp: Stamp{ID: "r"}, State: "PREPARING", Version: Version{Spec: Spec{Draft: d}}}}
	weak := ruleengine.Runtime{Advanced: true, Limits: ruleengine.Cost{Nodes: 1}}
	v, err := buildView(ctx, s, weak)
	require.Error(t, err)
	require.Nil(t, v)
	require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	v, err = buildView(ctx, s, ruleengine.Runtime{Advanced: true})
	require.NoError(t, err)
	require.Empty(t, v.entries)
	require.NotNil(t, v.plans["r"].main)
	require.NotZero(t, v.readyDigest)
}
