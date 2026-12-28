//go:build integration

package data

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

func TestPinnedReleaseHistory(t *testing.T) {
	pools := testkit.Open(t)
	clk := clock.NewFake(time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC))
	s := &Store{DB: pools.App, Clock: clk}
	q := catalog.Query{Actor: catalog.Actor{ID: idgen.NewString(), TenantID: idgen.NewString()}, Limit: 100}
	ctx := t.Context()
	require.NoError(t, s.Ensure(ctx, q.TenantID))
	var generation int64
	publish := func(b catalog.Binding, enabled bool, refs ...catalog.Dependency) string {
		t.Helper()
		generation++
		clk.Advance(time.Minute)
		r := historyRelease(t, q, b, enabled, refs, clk.Now(), generation)
		err := s.InTx(ctx, q.TenantID, func(ctx context.Context) error {
			for _, write := range []func(context.Context, catalog.Release, string) error{
				s.insertVersion, s.insertGrant, s.insertRelease, s.publishItems, s.references,
			} {
				if err := write(ctx, r, "user:"+q.Actor.ID); err != nil {
					return err
				}
			}
			return s.Activate(ctx, r, nil)
		})
		require.NoError(t, err)
		return r.Version.ID
	}
	binding := func() catalog.Binding {
		return catalog.Binding{
			Stamp: catalog.Stamp{
				ID:        idgen.NewString(),
				TenantID:  q.TenantID,
				Revision:  1,
				CreatedAt: clk.Now(),
				UpdatedAt: clk.Now(),
			},
			RuleID: idgen.NewString(),
		}
	}
	child, parent, other := binding(), binding(), binding()
	first := publish(child, true)
	active := publish(
		parent,
		true,
		catalog.Dependency{Kind: "BINDING", ID: child.ID, Revision: 1},
		catalog.Dependency{Kind: "VERSION", ID: first, Revision: 1},
	)
	disabled := publish(child, false)
	latest := publish(child, true)
	archived := publish(other, true)
	current := publish(other, true)
	clk.Advance(32 * 24 * time.Hour)
	require.ElementsMatch(t, []string{first, active, disabled, latest, current}, historyIDs(t, s, q))
	entries, err := s.History(ctx, q)
	require.NoError(t, err)
	require.Len(t, entries, 6)
	require.NotContains(t, historyIDs(t, s, q), archived)
	retired := publish(parent, false)
	clk.Advance(32 * 24 * time.Hour)
	require.ElementsMatch(t, []string{latest, current, retired}, historyIDs(t, s, q))
	q.TenantID = idgen.NewString()
	require.Empty(t, historyIDs(t, s, q))
}

func historyIDs(t *testing.T, s *Store, q catalog.Query) []string {
	t.Helper()
	var ids []string
	err := s.InTx(t.Context(), q.TenantID, func(ctx context.Context) error {
		entries, err := s.history(ctx, q, true)
		if err != nil {
			return err
		}
		for i := range entries {
			ids = append(ids, entries[i].Version.ID)
		}
		return nil
	})
	require.NoError(t, err)
	return ids
}

func historyRelease(
	t *testing.T,
	q catalog.Query,
	b catalog.Binding,
	enabled bool,
	refs []catalog.Dependency,
	at time.Time,
	generation int64,
) catalog.Release {
	t.Helper()
	stamp := func() catalog.Stamp {
		return catalog.Stamp{ID: idgen.NewString(), TenantID: q.TenantID, Revision: 1, CreatedAt: at, UpdatedAt: at}
	}
	draft := catalog.Draft{Definition: ruleengine.Definition{
		Trigger:       ruleengine.Trigger{Kind: ruleengine.Manual},
		FormatVersion: 1,
		EntryID:       "done",
		Nodes:         []ruleengine.Node{{ID: "done", Version: 1, Stop: &ruleengine.Stop{Reason: "ok"}}},
	}}
	spec := catalog.Spec{Draft: draft, References: refs}
	raw, err := encode(spec)
	require.NoError(t, err)
	return catalog.Release{
		Stamp:       stamp(),
		TaskID:      idgen.NewString(),
		Operation:   "PUBLISH",
		EffectiveAt: at,
		Generation:  generation,
		Base:        generation - 1,
		Version:     catalog.Version{Stamp: stamp(), RuleID: b.RuleID, Digest: sha256.Sum256(raw), Spec: spec},
		Grant: workflow.Grant{
			ID:             idgen.NewString(),
			AuthorizerID:   q.Actor.ID,
			TenantEpoch:    1,
			PrincipalEpoch: 1,
			GrantEpoch:     1,
		},
		Items: []catalog.Item{{Binding: b, Enabled: enabled}},
	}
}
