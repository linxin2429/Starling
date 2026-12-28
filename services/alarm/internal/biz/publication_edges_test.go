package biz_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

func prepared(t *testing.T) (*testutil.Fixture, biz.Resource) {
	t.Helper()
	f := testutil.New()
	r := f.Create(t, biz.Policy, f.Definition())
	c := f.Command(r.ID, "policy", "published")
	p := biz.Publication{Kind: r.Kind, Expected: r.Revision}
	out, err := f.Engine.Publish(f.Context(t), c, p)
	require.NoError(t, err)
	replay, err := f.Engine.Publish(f.Context(t), c, p)
	require.NoError(t, err)
	require.Equal(t, out, replay)
	p.Expected = out.Revision
	_, err = f.Engine.Publish(f.Context(t), f.Command(r.ID, "policy", "published"), p)
	require.ErrorIs(t, err, biz.ErrInUse)
	return f, out
}

func workOf(t *testing.T, f *testutil.Fixture, kind string) biz.Work {
	t.Helper()
	jobs, err := f.Engine.Claim(t.Context())
	require.NoError(t, err)
	var selected biz.Work
	for i := range jobs {
		w := jobs[i]
		if w.Kind == kind {
			selected = w
		} else {
			require.NoError(t, f.Engine.Process(t.Context(), w))
		}
	}
	require.NotEmpty(t, selected.ID)
	return selected
}

func TestBindingClaims(t *testing.T) {
	for name, mutate := range map[string]func(*biz.Binding){
		"unexpected policy":   func(b *biz.Binding) { b.PolicyID = idgen.NewString() },
		"unexpected revision": func(b *biz.Binding) { b.Expected++ },
		"unexpected active":   func(b *biz.Binding) { b.Active++ },
		"rejected active":     func(b *biz.Binding) { b.State = biz.Failed },
		"wrong mode":          func(b *biz.Binding) { b.State = biz.Disabled },
		"absent result":       func(b *biz.Binding) { b.State = "" },
		"malformed version":   func(b *biz.Binding) { b.VersionID = "" },
	} {
		t.Run(name, func(t *testing.T) {
			f, r := prepared(t)
			w := workOf(t, f, biz.Sync)
			ctx := t.Context()
			v, err := f.Memory.Release(ctx, r.Kind, r.ID, r.Desired)
			require.NoError(t, err)
			good, err := f.Manage(ctx, v, false)
			require.NoError(t, err)
			bad := good
			mutate(&bad)
			f.Managed[r.Desired] = bad
			require.Error(t, f.Engine.Process(ctx, w))
			require.Equal(t, biz.Preparing, f.Memory.Configs[r.ID].Status)
			f.Managed[r.Desired] = good
			f.Clock.Advance(2 * time.Second)
			f.Drain(t)
			require.Equal(t, biz.Active, f.Memory.Configs[r.ID].Status)
			require.Len(t, f.Managed, 1)
		})
	}
}

func TestBindingRecovery(t *testing.T) {
	for _, mode := range []string{"pending", "paused", "future", "denied", "unavailable", "stale"} {
		t.Run(mode, func(t *testing.T) {
			f, r := prepared(t)
			ctx, e := t.Context(), f.Engine
			v, err := f.Memory.Release(ctx, r.Kind, r.ID, r.Desired)
			require.NoError(t, err)
			gate := e.Gate
			w := workOf(t, f, biz.Sync)
			switch mode {
			case "paused":
				e.Gate = rollout.Gate{}
			case "denied":
				f.ManageError = biz.ErrDenied
			case "unavailable":
				f.GrantError = biz.ErrUnavailable
			case "pending", "future":
				out, err := f.Manage(ctx, v, false)
				require.NoError(t, err)
				if mode == "pending" {
					out.State = "PENDING"
				} else {
					out.EffectiveAt = f.Clock.Now().Add(time.Minute)
				}
				f.Managed[v.Revision] = out
			case "stale":
				r.Desired++
				f.Memory.Configs[r.ID] = r
			}
			err = e.Process(ctx, w)
			if mode == "unavailable" {
				require.ErrorIs(t, err, biz.ErrUnavailable)
			} else {
				require.NoError(t, err)
			}
			if mode == "denied" {
				require.Equal(t, biz.Failed, f.Memory.Configs[r.ID].Status)
				return
			}
			require.Equal(t, biz.Preparing, f.Memory.Configs[r.ID].Status)
			if mode == "stale" {
				require.Empty(t, f.Managed)
				return
			}
			f.GrantError = nil
			e.Gate = gate
			if mode == "pending" {
				b := f.Managed[v.Revision]
				b.State = biz.Active
				f.Managed[v.Revision] = b
			}
			f.Clock.Advance(time.Minute)
			f.Drain(t)
			require.Equal(t, biz.Active, f.Memory.Configs[r.ID].Status)
		})
	}
}

type dependency struct {
	biz.Peers
	block string
}

func (d dependency) Route(ctx context.Context, tenant string, r biz.Route) (biz.Route, error) {
	if d.block == r.ID {
		return biz.Route{}, biz.ErrRoute
	}
	return d.Peers.Route(ctx, tenant, r)
}

func (d dependency) VerifyDefinition(_ context.Context, _ string, _ biz.Scope, _ biz.Spec) (biz.Population, error) {
	if d.block == "product" {
		return biz.Population{}, biz.ErrUnavailable
	}
	return biz.Population{Objects: 4, Disabled: 2, DifferentProduct: 3}, nil
}

func (d dependency) Fences(ctx context.Context, r biz.Release) (biz.FencePage, error) {
	switch d.block {
	case "unavailable":
		return biz.FencePage{}, biz.ErrUnavailable
	case "old":
		return biz.FencePage{Previous: 0}, nil
	}
	return d.Peers.Fences(ctx, r)
}

func TestPublicationValidation(t *testing.T) {
	f := testutil.New()
	ctx, e := f.Context(t), f.Engine
	d := f.Definition()
	last := biz.Route{ID: idgen.NewString(), Revision: 1}
	d.Escalations = []biz.Escalation{{Offset: time.Minute, Route: last}}
	r := f.Create(t, biz.Policy, d)
	for _, blocked := range []string{d.Route.ID, last.ID, "product"} {
		e.Peers = dependency{Peers: f, block: blocked}
		_, err := e.Publish(ctx, f.Command(r.ID, "policy", "published"), biz.Publication{Kind: r.Kind, Expected: r.Revision})
		require.Error(t, err)
		require.Empty(t, f.Memory.Versions)
	}
	e.Peers = dependency{Peers: f}
	impact, err := e.Preview(ctx, f.Command(r.ID, "policy", "preview"))
	require.NoError(t, err)
	require.Contains(t, impact.Diagnostics, "EXCLUDED_DISABLED=2")
	require.Contains(t, impact.Diagnostics, "EXCLUDED_PRODUCT=3")
	for _, input := range []biz.Publication{
		{Kind: r.Kind, Expected: r.Revision, Rollback: 100},
		{Kind: r.Kind, Expected: r.Revision, Disable: true},
	} {
		_, err := e.Publish(ctx, f.Command(r.ID, "policy", "publish"), input)
		require.Error(t, err)
	}
	f.Memory.ReferenceError = biz.ErrInUse
	_, err = e.Publish(ctx, f.Command(r.ID, "policy", "publish"), biz.Publication{Kind: r.Kind, Expected: r.Revision})
	require.ErrorIs(t, err, biz.ErrInUse)
	f.Memory.ReferenceError = nil
	e.Config.Storm.MaxMembers = 5
	d.Storm = &biz.Storm{Window: time.Minute, Threshold: 6}
	r = f.Create(t, biz.Policy, d)
	impact, err = e.Preview(ctx, f.Command(r.ID, "policy", "preview"))
	require.NoError(t, err)
	require.Contains(t, impact.Diagnostics, "ALARM_POLICY_INVALID")
	_, err = e.Publish(ctx, f.Command(r.ID, "policy", "publish"), biz.Publication{Kind: r.Kind, Expected: r.Revision})
	require.ErrorIs(t, err, biz.ErrPolicy)
}

func TestFenceEvidence(t *testing.T) {
	for _, mode := range []string{"unavailable", "old", "invalid", "behind", "incompatible"} {
		t.Run(mode, func(t *testing.T) {
			f, p := fixture(t)
			e, ctx := f.Engine, f.Context(t)
			f.Apply(t, f.Signal(p, 1, biz.Raise))
			f.Drain(t)
			_, err := e.Publish(ctx, f.Command(p.ID, "policy", "publish"), biz.Publication{Kind: p.Kind, Expected: p.Revision})
			require.NoError(t, err)
			require.NoError(t, e.Process(ctx, workOf(t, f, biz.Sync)))
			require.Equal(t, biz.Handover, f.Memory.Configs[p.ID].Status)
			e.Peers = dependency{Peers: f, block: mode}
			valid := biz.Fence{Object: biz.Object{ProductID: f.Product, DeviceID: f.Device}, Final: 1, Compatible: true}
			x := valid
			switch mode {
			case "invalid":
				x.Final = -1
			case "behind":
				x.Final = 0
			case "incompatible":
				x.Compatible = false
			}
			f.FencesList = []biz.Fence{x}
			err = e.Process(ctx, workOf(t, f, biz.HandoffSync))
			if mode == "incompatible" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Equal(t, p.Active, f.Memory.Configs[p.ID].Active)
				e.Peers = f
				f.FencesList = []biz.Fence{valid}
			}
			f.Clock.Advance(2 * time.Second)
			f.Drain(t)
			require.Equal(t, int64(2), f.Memory.Configs[p.ID].Active)
		})
	}
}
