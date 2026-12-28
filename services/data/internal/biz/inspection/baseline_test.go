package inspection

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

type seedStore struct {
	b       Baseline
	calls   []bool
	pages   map[string]query.TargetPage
	current query.TargetPage
	failAt  string
	strong  bool
}

func (s *seedStore) fail(action string) error {
	if s.failAt == action {
		return context.DeadlineExceeded
	}
	return nil
}

func (s *seedStore) ClaimBaseline(context.Context, uuid.UUID) (Baseline, error) {
	return s.b, s.fail("claim")
}

func (s *seedStore) StageBaseline(_ context.Context, _ Baseline, _ []Seed, final bool) error {
	s.calls = append(s.calls, final)
	return s.fail("stage")
}

func (s *seedStore) BaselinePage(_ context.Context, _ uuid.UUID, token string) (query.TargetPage, error) {
	s.current = s.pages[token]
	return s.current, s.fail("list")
}

func (s *seedStore) CurrentTargets(_ context.Context, a query.Actor, sel query.Selection) (query.TargetPage, error) {
	s.strong = a.TenantID == s.b.TenantID && a.Scope.DataScope == principal.ScopeAll && a.Scope.RequireCurrent &&
		sel.Connectivity == s.b.FinishedAt.IsZero() && len(sel.IDs) == len(s.current.Items) && !sel.Enumerate
	result := query.TargetPage{Items: s.current.Items}
	if s.failAt == "missing" {
		result.Items = nil
	}
	return result, s.fail("current")
}

func newSeedStore() *seedStore {
	cut := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	device := func(created time.Time) query.Device {
		return query.Device{
			Target: query.Target{DeviceID: idgen.New(), ProductID: idgen.New()}, CreatedAt: created,
		}
	}
	return &seedStore{
		b: Baseline{
			TenantID: idgen.New(), BatchID: idgen.New(), SourceEpoch: idgen.New(),
			CutAt: cut, Target: cut.Add(time.Hour),
		},
		pages: map[string]query.TargetPage{
			"":     {Items: []query.Device{device(cut.Add(-time.Hour))}, Next: "next"},
			"next": {Items: []query.Device{device(cut.Add(time.Second))}},
		},
	}
}

func TestInspectionSeedValidation(t *testing.T) {
	s := newSeedStore()
	p, b := s.pages[""], s.b
	d := p.Items[0]
	initial, err := SeedPage(b, p, query.TargetPage{Items: []query.Device{d}})
	require.NoError(t, err)
	require.Zero(t, initial[0].Prefix.Epoch)
	d.Epoch, d.Rank, d.ChangedAt = 4, 3, b.CutAt.Add(-time.Minute)
	initial, err = SeedPage(b, p, query.TargetPage{Items: []query.Device{d}})
	require.NoError(t, err)
	require.Equal(t, d.ChangedAt, initial[0].Prefix.EffectiveAt)
	for _, change := range []func(*query.Device){
		func(d *query.Device) { d.Disabled = !d.Disabled },
		func(d *query.Device) { d.DeviceID = idgen.New() },
		func(d *query.Device) { d.ProductID = idgen.New() },
		func(d *query.Device) { d.ChangedAt = b.CutAt },
		func(d *query.Device) { d.CreatedAt = b.CutAt },
		func(d *query.Device) { d.Rank = 4 },
	} {
		invalid := d
		change(&invalid)
		_, err = SeedPage(b, p, query.TargetPage{Items: []query.Device{invalid}})
		require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	}
	b.FinishedAt = b.CutAt
	existing, err := SeedPage(b, p, query.TargetPage{Items: []query.Device{d}})
	require.NoError(t, err)
	require.Empty(t, existing)
	added := s.pages["next"]
	created, err := SeedPage(b, added, added)
	require.NoError(t, err)
	require.True(t, created[0].Creation)
	require.Equal(t, added.Items[0].CreatedAt, created[0].Prefix.CutAt)
}

func TestInspectionSeeds(t *testing.T) {
	for _, failAt := range []string{"", "list", "current", "missing", "stage", "cycle", "cancel"} {
		s := newSeedStore()
		s.failAt = failAt
		ctx := t.Context()
		if failAt == "cycle" {
			s.pages["next"] = s.pages[""]
		}
		if failAt == "cancel" {
			work, cancel := context.WithCancel(ctx)
			cancel()
			ctx = work
		}
		err := CollectSeeds(ctx, s, s, s.b)
		if failAt != "" {
			require.Error(t, err)
			require.NotContains(t, s.calls, true)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, []bool{false, true}, s.calls)
		require.True(t, s.strong)
	}
}
